use bincode::Options as _;

use crate::frame_info::PlayerInput;
use crate::network::compression::{decode, encode, MAX_DECODED_INPUT_BYTES};
use crate::network::messages::{
    ChecksumReport, ConnectionStatus, Input, InputAck, Message, MessageBody, MessageHeader,
    QualityReply, QualityReport, SyncReply, SyncRequest,
};
use crate::network::udp_socket::RECV_BUFFER_SIZE;
use crate::time_sync::TimeSync;
use crate::{
    Config, DesyncDetection, Frame, GgrsError, NonBlockingSocket, PlayerHandle, NULL_FRAME,
};
use tracing::{trace, warn};

use instant::{Duration, Instant};
use std::collections::vec_deque::Drain;
use std::collections::{HashMap, VecDeque};
use std::convert::TryFrom;
use std::ops::Add;

use super::network_stats::NetworkStats;

const NUM_SYNC_PACKETS: u32 = 5;
const UDP_SHUTDOWN_TIMER: u64 = 5000;
pub(crate) const PENDING_OUTPUT_SIZE: usize = 128;
/// How often to re-send handshake packets while waiting for the remote to respond.
/// Only active during the synchronization phase (typically < 1 second).
const SYNC_RETRY_INTERVAL: Duration = Duration::from_millis(200);
/// Upper bound on outstanding handshake nonces. Each retry adds one and a peer
/// that never answers keeps the session synchronizing forever, so the set must
/// stay bounded.
const MAX_SYNC_REQUESTS: usize = 64;
/// How often to re-send input packets that have not yet been acknowledged by the remote.
/// At 60 FPS inputs are already sent every ~16ms; this is the explicit retry floor for
/// cases where a packet is dropped and no subsequent frame sends cover it in time.
const RUNNING_RETRY_INTERVAL: Duration = Duration::from_millis(200);
/// How often to send a keepalive packet when there is no other outgoing traffic.
/// Prevents the remote's disconnect timer from firing during pauses or low-input periods.
/// Must be well below `disconnect_timeout` (default 2 s).
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_millis(200);
/// How often to send a quality/ping report to the remote.
/// Drives the rolling RTT and frame-advantage estimates exposed by `network_stats()`;
/// at 200 ms this gives ~5 stat updates per second.
const QUALITY_REPORT_INTERVAL: Duration = Duration::from_millis(200);
/// Number of old checksums to keep in memory
pub const MAX_CHECKSUM_HISTORY_SIZE: usize = 32;

fn millis_since_epoch() -> u128 {
    #[cfg(not(target_arch = "wasm32"))]
    {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            // A clock set before the Unix epoch must not crash the network loop;
            // a zero timestamp simply makes the peer's RTT sample stale.
            .unwrap_or_default()
            .as_millis()
    }
    #[cfg(target_arch = "wasm32")]
    {
        js_sys::Date::new_0().get_time() as u128
    }
}

// byte-encoded data representing the inputs of a client, possibly for multiple players at the same time
#[derive(Clone)]
pub(crate) struct InputBytes {
    /// The frame to which this info belongs to. -1/[`NULL_FRAME`] represents an invalid frame
    pub frame: Frame,
    /// An input buffer that will hold input data
    pub bytes: Vec<u8>,
}

impl InputBytes {
    fn zeroed<T: Config>(num_players: usize) -> Self {
        let input_size =
            bincode::serialized_size(&T::Input::default()).expect("input serialization failed");
        let size = (input_size as usize) * num_players;
        Self {
            frame: NULL_FRAME,
            bytes: vec![0; size],
        }
    }

    pub(crate) fn from_inputs<T: Config>(
        num_players: usize,
        inputs: &HashMap<PlayerHandle, PlayerInput<T::Input>>,
    ) -> Self {
        let mut bytes = Vec::new();
        let mut frame = NULL_FRAME;
        // in ascending order
        for handle in 0..num_players {
            if let Some(input) = inputs.get(&handle) {
                assert!(frame == NULL_FRAME || input.frame == NULL_FRAME || frame == input.frame);
                if input.frame != NULL_FRAME {
                    frame = input.frame;
                }

                bincode::serialize_into(&mut bytes, &input.input)
                    .expect("input serialization failed");
            }
        }
        Self { frame, bytes }
    }

    fn to_player_inputs<T: Config>(
        &self,
        num_players: usize,
    ) -> Result<Vec<PlayerInput<T::Input>>, String> {
        if num_players == 0 {
            return Err("packet has no player inputs to decode".to_owned());
        }
        if !self.bytes.len().is_multiple_of(num_players) {
            return Err(format!(
                "input byte length {} is not divisible by player count {num_players}",
                self.bytes.len()
            ));
        }

        let mut player_inputs = Vec::new();
        let size = self.bytes.len() / num_players;
        for p in 0..num_players {
            let start = p * size;
            let end = start + size;
            let player_byte_slice = &self.bytes[start..end];
            // Preserve bincode's fixed-int wire format and require the input
            // to consume the entire player byte slice: otherwise a peer can
            // pad a small input with trailing bytes that would be retained as
            // a decode reference for later delta-encoded packets.
            //
            // Note that bincode 1.3 ignores `with_limit` when deserializing
            // from a slice, so the slice itself is the only bound. Custom
            // `Input` deserializers must enforce their own allocation bounds
            // on untrusted length prefixes.
            let decoder = bincode::DefaultOptions::new()
                .with_fixint_encoding()
                .reject_trailing_bytes();
            let input: T::Input = decoder
                .deserialize(player_byte_slice)
                .map_err(|e| format!("failed to deserialize input for player {p}: {e}"))?;
            player_inputs.push(PlayerInput::new(self.frame, input));
        }
        Ok(player_inputs)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Event<T>
where
    T: Config,
{
    /// The session is currently synchronizing with the remote client. It will continue until `count` reaches `total`.
    Synchronizing { total: u32, count: u32 },
    /// The session is now synchronized with the remote client.
    Synchronized,
    /// The session has received an input from the remote client. This event will not be forwarded to the user.
    Input {
        input: PlayerInput<T::Input>,
        player: PlayerHandle,
    },
    /// The remote client has disconnected.
    Disconnected,
    /// The session has not received packets from the remote client since `disconnect_timeout` ms.
    NetworkInterrupted { disconnect_timeout: u128 },
    /// Sent only after a `NetworkInterrupted` event, if communication has resumed.
    NetworkResumed,
}

#[derive(Debug, PartialEq, Eq)]
enum ProtocolState {
    Initializing,
    Synchronizing,
    Running,
    Disconnected,
    Shutdown,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(crate) struct PendingChecksum {
    pub(crate) checksum: u128,
    pub(crate) sequence: u64,
    pub(crate) status_digest: u64,
}

pub(crate) struct UdpProtocol<T>
where
    T: Config,
{
    num_players: usize,
    handles: Vec<PlayerHandle>,
    send_queue: VecDeque<Message>,
    event_queue: VecDeque<Event<T>>,

    // state
    state: ProtocolState,
    sync_remaining_roundtrips: u32,
    sync_random_requests: VecDeque<u32>,
    running_last_quality_report: Instant,
    running_last_input_recv: Instant,
    disconnect_notify_sent: bool,
    disconnect_event_sent: bool,

    // constants
    disconnect_timeout: Duration,
    disconnect_notify_start: Duration,
    shutdown_timeout: Instant,
    fps: usize,
    magic: u16,

    // the other client
    peer_addr: T::Address,
    remote_magic: u16,
    peer_connect_status: Vec<ConnectionStatus>,

    // input compression
    pending_output: VecDeque<InputBytes>,
    last_acked_input: InputBytes,
    recv_inputs: HashMap<Frame, InputBytes>,
    /// The highest frame in `recv_inputs`, tracked so we don't scan the map for it.
    last_recv_frame: Frame,

    // time sync
    time_sync_layer: TimeSync,
    local_frame_advantage: i32,
    remote_frame_advantage: i32,

    // network
    stats_start_time: u128,
    round_trip_time: u128,
    last_send_time: Instant,
    last_sync_request_time: Instant,
    last_recv_time: Instant,

    // debug desync
    pub(crate) pending_checksums: HashMap<Frame, PendingChecksum>,
    desync_detection: DesyncDetection,
    checksum_sequence: u64,
}

impl<T: Config> PartialEq for UdpProtocol<T> {
    fn eq(&self, other: &Self) -> bool {
        self.peer_addr == other.peer_addr
    }
}

impl<T: Config> UdpProtocol<T> {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        mut handles: Vec<PlayerHandle>,
        peer_addr: T::Address,
        num_players: usize,
        local_players: usize,
        disconnect_timeout: Duration,
        disconnect_notify_start: Duration,
        fps: usize,
        desync_detection: DesyncDetection,
    ) -> Self {
        let mut magic = rand::random::<u16>();
        while magic == 0 {
            magic = rand::random::<u16>();
        }

        handles.sort_unstable();
        let recv_player_num = handles.len();

        // peer connection status
        let mut peer_connect_status = Vec::new();
        for _ in 0..num_players {
            peer_connect_status.push(ConnectionStatus::default());
        }

        // received input history
        let mut recv_inputs = HashMap::new();
        recv_inputs.insert(NULL_FRAME, InputBytes::zeroed::<T>(recv_player_num));

        Self {
            num_players,
            handles,
            send_queue: VecDeque::new(),
            event_queue: VecDeque::new(),

            // state
            state: ProtocolState::Initializing,
            sync_remaining_roundtrips: NUM_SYNC_PACKETS,
            sync_random_requests: VecDeque::new(),
            running_last_quality_report: Instant::now(),
            running_last_input_recv: Instant::now(),
            disconnect_notify_sent: false,
            disconnect_event_sent: false,

            // constants
            disconnect_timeout,
            disconnect_notify_start,
            shutdown_timeout: Instant::now(),
            fps,
            magic,

            // the other client
            peer_addr,
            remote_magic: 0,
            peer_connect_status,

            // input compression
            pending_output: VecDeque::with_capacity(PENDING_OUTPUT_SIZE),
            last_acked_input: InputBytes::zeroed::<T>(local_players),
            recv_inputs,
            last_recv_frame: NULL_FRAME,

            // time sync
            time_sync_layer: TimeSync::new(),
            local_frame_advantage: 0,
            remote_frame_advantage: 0,

            // network
            stats_start_time: 0,
            round_trip_time: 0,
            last_send_time: Instant::now(),
            last_sync_request_time: Instant::now(),
            last_recv_time: Instant::now(),

            // debug desync
            pending_checksums: HashMap::new(),
            desync_detection,
            checksum_sequence: 0,
        }
    }

    pub(crate) fn update_local_frame_advantage(&mut self, local_frame: Frame) {
        if local_frame == NULL_FRAME || self.last_recv_frame == NULL_FRAME {
            return;
        }
        // Estimate which frame the other client is on by looking at the last frame they gave us plus some delta for the packet roundtrip time.
        // RTT and FPS are both peer/config controlled. Use saturating
        // arithmetic so an absurd pong value or FPS cannot overflow the
        // frame-advantage estimate.
        let ping = i32::try_from(self.round_trip_time / 2).unwrap_or(i32::MAX);
        let fps = i32::try_from(self.fps).unwrap_or(i32::MAX);
        let ping_frames = ping.saturating_mul(fps) / 1000;
        let remote_frame = self.last_recv_frame.saturating_add(ping_frames);
        // Our frame "advantage" is how many frames behind the remote client we are. (It's an advantage because they will have to predict more often)
        self.local_frame_advantage = remote_frame.saturating_sub(local_frame);
    }

    pub(crate) fn network_stats(&self) -> Result<NetworkStats, GgrsError> {
        if self.state != ProtocolState::Synchronizing && self.state != ProtocolState::Running {
            return Err(GgrsError::NotSynchronized);
        }

        let now = millis_since_epoch();
        let seconds = now.saturating_sub(self.stats_start_time) / 1000;
        if seconds == 0 {
            return Err(GgrsError::NotEnoughData);
        }

        Ok(NetworkStats {
            ping: self.round_trip_time,
            send_queue_len: self.pending_output.len(),
            local_frames_behind: self.local_frame_advantage,
            remote_frames_behind: self.remote_frame_advantage,
        })
    }

    pub(crate) fn handles(&self) -> &Vec<PlayerHandle> {
        &self.handles
    }

    pub(crate) fn pending_output_len(&self) -> usize {
        self.pending_output.len()
    }

    #[cfg(test)]
    pub(crate) fn mark_running_for_test(&mut self) {
        self.state = ProtocolState::Running;
    }

    pub(crate) fn is_synchronized(&self) -> bool {
        self.state == ProtocolState::Running
            || self.state == ProtocolState::Disconnected
            || self.state == ProtocolState::Shutdown
    }

    pub(crate) fn is_running(&self) -> bool {
        self.state == ProtocolState::Running
    }

    #[cfg(test)]
    pub(crate) fn set_peer_connect_status_for_test(
        &mut self,
        index: usize,
        status: ConnectionStatus,
    ) {
        self.peer_connect_status[index] = status;
    }

    pub(crate) fn is_handling_message(&self, addr: &T::Address) -> bool {
        self.peer_addr == *addr
    }

    pub(crate) fn peer_connect_status(&self, handle: PlayerHandle) -> ConnectionStatus {
        self.peer_connect_status[handle]
    }

    pub(crate) fn disconnect(&mut self) {
        if self.state == ProtocolState::Shutdown {
            return;
        }

        self.state = ProtocolState::Disconnected;
        // schedule the timeout which will lead to shutdown
        self.shutdown_timeout = Instant::now().add(Duration::from_millis(UDP_SHUTDOWN_TIMER));
    }

    pub(crate) fn synchronize(&mut self) {
        assert_eq!(self.state, ProtocolState::Initializing);
        self.state = ProtocolState::Synchronizing;
        self.sync_remaining_roundtrips = NUM_SYNC_PACKETS;
        self.stats_start_time = millis_since_epoch();
        self.send_sync_request();
    }

    pub(crate) fn average_frame_advantage(&self) -> i32 {
        self.time_sync_layer.average_frame_advantage()
    }

    pub(crate) fn peer_addr(&self) -> T::Address {
        self.peer_addr.clone()
    }

    pub(crate) fn poll(&mut self, connect_status: &[ConnectionStatus]) -> Drain<'_, Event<T>> {
        let now = Instant::now();
        match self.state {
            ProtocolState::Synchronizing => {
                // some time has passed, let us send another sync request
                if self.last_sync_request_time + SYNC_RETRY_INTERVAL < now {
                    self.send_sync_request();
                }
            }
            ProtocolState::Running => {
                // resend pending inputs, if some time has passed without sending or receiving inputs
                if self.running_last_input_recv + RUNNING_RETRY_INTERVAL < now {
                    self.send_pending_output(connect_status);
                    self.running_last_input_recv = Instant::now();
                }

                // periodically send a quality report
                if self.running_last_quality_report + QUALITY_REPORT_INTERVAL < now {
                    self.send_quality_report();
                }

                // send keep alive packet if we didn't send a packet for some time
                if self.last_send_time + KEEP_ALIVE_INTERVAL < now {
                    self.send_keep_alive();
                }

                // trigger a NetworkInterrupted event if we didn't receive a packet for some time
                if !self.disconnect_notify_sent
                    && now.saturating_duration_since(self.last_recv_time)
                        > self.disconnect_notify_start
                {
                    let duration: Duration = self
                        .disconnect_timeout
                        .saturating_sub(self.disconnect_notify_start);
                    self.event_queue.push_back(Event::NetworkInterrupted {
                        disconnect_timeout: Duration::as_millis(&duration),
                    });
                    self.disconnect_notify_sent = true;
                }

                // if we pass the disconnect_timeout threshold, send an event to disconnect
                if !self.disconnect_event_sent
                    && now.saturating_duration_since(self.last_recv_time) > self.disconnect_timeout
                {
                    self.event_queue.push_back(Event::Disconnected);
                    self.disconnect_event_sent = true;
                }
            }
            ProtocolState::Disconnected => {
                if self.shutdown_timeout < Instant::now() {
                    self.state = ProtocolState::Shutdown;
                }
            }
            ProtocolState::Initializing | ProtocolState::Shutdown => (),
        }
        self.event_queue.drain(..)
    }

    fn pop_pending_output(&mut self, ack_frame: Frame) {
        while !self.pending_output.is_empty() {
            if let Some(input) = self.pending_output.front() {
                if input.frame <= ack_frame {
                    self.last_acked_input = self
                        .pending_output
                        .pop_front()
                        .expect("Expected input to exist");
                } else {
                    break;
                }
            }
        }
    }

    /*
     *  SENDING MESSAGES
     */

    pub(crate) fn send_all_messages(
        &mut self,
        socket: &mut Box<dyn NonBlockingSocket<T::Address>>,
    ) {
        if self.state == ProtocolState::Shutdown {
            trace!(
                "Protocol is shutting down; dropping {} messages",
                self.send_queue.len()
            );
            self.send_queue.drain(..);
            return;
        }

        if self.send_queue.is_empty() {
            // avoid log spam if there's nothing to send
            return;
        }

        let num_messages = self.send_queue.len();
        trace!("Sending {num_messages} messages over socket");
        for msg in self.send_queue.drain(..) {
            socket.send_to(&msg, &self.peer_addr);
        }
    }

    pub(crate) fn send_input(
        &mut self,
        inputs: &HashMap<PlayerHandle, PlayerInput<T::Input>>,
        connect_status: &[ConnectionStatus],
    ) {
        if self.state != ProtocolState::Running {
            return;
        }

        let endpoint_data = InputBytes::from_inputs::<T>(self.num_players, inputs);
        self.send_input_bytes(endpoint_data, connect_status);
    }

    pub(crate) fn send_input_bytes(
        &mut self,
        endpoint_data: InputBytes,
        connect_status: &[ConnectionStatus],
    ) {
        if self.state != ProtocolState::Running {
            return;
        }

        // we should never have so much pending input for a remote player (if they didn't ack, we should stop at MAX_PREDICTION_THRESHOLD)
        // this is a spectator that didn't ack our input, we just disconnect them.
        // Never encode more than PENDING_OUTPUT_SIZE pending inputs into a
        // packet: the receiver rejects any packet that decodes to more than
        // that, and a single call can send many confirmed inputs at once.
        if self.pending_output.len() >= PENDING_OUTPUT_SIZE {
            if !self.disconnect_event_sent {
                self.event_queue.push_back(Event::Disconnected);
                self.disconnect_event_sent = true;
            }
            return;
        }
        // A single input whose length prefix plus payload exceeds the
        // receiver's decoded-stream limit can never be delivered. Treat it the
        // same way as overflowing the pending window: report one disconnect
        // instead of queueing an input the peer is guaranteed to reject.
        if 4usize.saturating_add(endpoint_data.bytes.len()) > MAX_DECODED_INPUT_BYTES {
            warn!(
                "Refusing to send input for frame {}: serialized size {} exceeds decoded input limit {}",
                endpoint_data.frame, endpoint_data.bytes.len(), MAX_DECODED_INPUT_BYTES
            );
            if !self.disconnect_event_sent {
                self.event_queue.push_back(Event::Disconnected);
                self.disconnect_event_sent = true;
            }
            return;
        }

        // register the input and advantages in the time sync layer
        self.time_sync_layer.advance_frame(
            endpoint_data.frame,
            self.local_frame_advantage,
            self.remote_frame_advantage,
        );

        self.pending_output.push_back(endpoint_data);
        self.send_pending_output(connect_status);
    }

    fn send_pending_output(&mut self, connect_status: &[ConnectionStatus]) {
        let mut body = Input::default();

        if let Some(input) = self.pending_output.front() {
            assert!(
                self.last_acked_input.frame == NULL_FRAME
                    || self.last_acked_input.frame.saturating_add(1) == input.frame
            );
            body.start_frame = input.frame;
            body.base_frame = self.last_acked_input.frame;

            // Encode only the largest leading prefix whose inputs plus their
            // 4-byte length prefixes fit in the receiver's decoded-stream
            // limit. Remaining inputs stay pending until the earlier ones are
            // acknowledged.
            let mut selected_bytes = 0usize;
            let mut selected_count = 0usize;
            let mut prefix_decoded_bytes = Vec::with_capacity(PENDING_OUTPUT_SIZE);
            for pending in &self.pending_output {
                let item_bytes = 4usize.saturating_add(pending.bytes.len());
                let Some(next_total) = selected_bytes.checked_add(item_bytes) else {
                    break;
                };
                if next_total > MAX_DECODED_INPUT_BYTES {
                    break;
                }
                selected_bytes = next_total;
                selected_count += 1;
                prefix_decoded_bytes.push(selected_bytes);
            }
            if selected_count == 0 {
                warn!(
                    "Cannot encode any pending input: first input serialized size {} exceeds decoded input limit {}",
                    4usize.saturating_add(input.bytes.len()),
                    MAX_DECODED_INPUT_BYTES
                );
                if !self.disconnect_event_sent {
                    self.event_queue.push_back(Event::Disconnected);
                    self.disconnect_event_sent = true;
                }
                return;
            }

            body.ack_frame = self.last_recv_frame;
            body.disconnect_requested = self.state == ProtocolState::Disconnected;
            connect_status.clone_into(&mut body.peer_connect_status);

            // Also bound the encoded prefix so the full serialized message fits
            // in the bundled socket's receive buffer, which drops larger
            // datagrams. The overhead is the serialized message size with an
            // empty input payload; always send at least one input so custom
            // sockets with larger datagrams keep working.
            let overhead = bincode::serialized_size(&Message {
                header: MessageHeader { magic: self.magic },
                body: MessageBody::Input(body.clone()),
            })
            .expect("input serialization failed");
            let max_encoded_bytes = (RECV_BUFFER_SIZE as u64).saturating_sub(overhead);
            let encode_prefix = |count: usize| {
                encode(
                    &self.last_acked_input.bytes,
                    self.pending_output.iter().take(count).map(|gi| &gi.bytes),
                )
            };
            // RLE encoding of a shorter prefix is not necessarily a prefix of
            // the longer encoding, so each candidate has to be re-encoded.
            // Try the largest prefix first; if it exceeds the receive buffer,
            // binary-search for the largest candidate that fits instead of
            // dropping one input at a time. Encoded size need not grow strictly
            // with the count, so picking a slightly shorter prefix is safe:
            // the remaining inputs stay pending.
            let full_encoded = encode_prefix(selected_count);
            let (selected_count, encoded) =
                if selected_count == 1 || full_encoded.len() as u64 <= max_encoded_bytes {
                    (selected_count, full_encoded)
                } else {
                    let mut low = 1usize;
                    let mut high = selected_count - 1;
                    let mut best: Option<(usize, Vec<u8>)> = None;
                    while low <= high {
                        let mid = low + (high - low) / 2;
                        let candidate = encode_prefix(mid);
                        if candidate.len() as u64 <= max_encoded_bytes {
                            best = Some((mid, candidate));
                            low = mid + 1;
                        } else if mid == 1 {
                            // Always send at least one input, even when it alone
                            // exceeds the budget, so custom sockets with larger
                            // datagrams keep working.
                            best = Some((1, candidate));
                            break;
                        } else {
                            high = mid - 1;
                        }
                    }
                    best.expect("binary search encodes at least one candidate")
                };
            body.bytes = encoded;
            let selected_bytes = prefix_decoded_bytes[selected_count - 1];
            trace!(
                "Encoded {} bytes from {} of {} pending output(s) into {} bytes",
                selected_bytes,
                selected_count,
                self.pending_output.len(),
                body.bytes.len()
            );

            self.queue_message(MessageBody::Input(body));
        }
    }

    fn send_input_ack(&mut self) {
        let body = InputAck {
            ack_frame: self.last_recv_frame,
        };

        self.queue_message(MessageBody::InputAck(body));
    }

    fn send_keep_alive(&mut self) {
        self.queue_message(MessageBody::KeepAlive);
    }

    fn send_sync_request(&mut self) {
        self.last_sync_request_time = Instant::now();
        let random_number = rand::random::<u32>();
        if self.sync_random_requests.len() >= MAX_SYNC_REQUESTS {
            // A peer that never replies keeps us in Synchronizing while poll
            // queues a fresh nonce every retry. Evict the oldest nonce so the
            // window stays bounded while recent retries still match.
            self.sync_random_requests.pop_front();
        }
        self.sync_random_requests.push_back(random_number);
        let body = SyncRequest {
            random_request: random_number,
        };
        self.queue_message(MessageBody::SyncRequest(body));
    }

    fn send_quality_report(&mut self) {
        self.running_last_quality_report = Instant::now();
        let body = QualityReport {
            frame_advantage: i16::try_from(
                self.local_frame_advantage
                    .clamp(i32::from(i16::MIN), i32::from(i16::MAX)),
            )
            .expect("local_frame_advantage should have been clamped into the range of an i16"),
            ping: millis_since_epoch(),
        };

        self.queue_message(MessageBody::QualityReport(body));
    }

    fn queue_message(&mut self, body: MessageBody) {
        trace!("Queuing message to {:?}: {:?}", self.peer_addr, body);

        // set the header
        let header = MessageHeader { magic: self.magic };
        let msg = Message { header, body };

        self.last_send_time = Instant::now();

        // add the packet to the back of the send queue
        self.send_queue.push_back(msg);
    }

    /*
     *  RECEIVING MESSAGES
     */

    pub(crate) fn handle_message(&mut self, msg: &Message) {
        trace!("Handling message from {:?}: {:?}", self.peer_addr, msg);

        // don't handle messages if shutdown
        if self.state == ProtocolState::Shutdown {
            trace!("Protocol is shutting down; ignoring message");
            return;
        }

        // filter packets that don't match the magic if we have set it already
        if self.remote_magic != 0 && msg.header.magic != self.remote_magic {
            trace!("Received message with wrong magic; ignoring");
            return;
        }

        // update time when we last received packages
        self.last_recv_time = Instant::now();

        // if the connection has been marked as interrupted, send an event to signal we are receiving again
        if self.disconnect_notify_sent && self.state == ProtocolState::Running {
            trace!("Received message on interrupted protocol; sending NetworkResumed event");
            self.disconnect_notify_sent = false;
            self.event_queue.push_back(Event::NetworkResumed);
        }

        // handle the message
        match &msg.body {
            MessageBody::SyncRequest(body) => self.on_sync_request(*body),
            MessageBody::SyncReply(body) => self.on_sync_reply(msg.header, *body),
            MessageBody::Input(body) => self.on_input(body),
            MessageBody::InputAck(body) => self.on_input_ack(*body),
            MessageBody::QualityReport(body) => self.on_quality_report(body),
            MessageBody::QualityReply(body) => self.on_quality_reply(body),
            MessageBody::ChecksumReport(body) => self.on_checksum_report(body),
            MessageBody::KeepAlive => (),
        }
    }

    /// Upon receiving a `SyncRequest`, answer with a `SyncReply` with the proper data
    fn on_sync_request(&mut self, body: SyncRequest) {
        let reply_body = SyncReply {
            random_reply: body.random_request,
        };
        self.queue_message(MessageBody::SyncReply(reply_body));
    }

    /// Upon receiving a `SyncReply`, check validity and either continue the synchronization process or conclude synchronization.
    fn on_sync_reply(&mut self, header: MessageHeader, body: SyncReply) {
        // ignore sync replies when not syncing
        if self.state != ProtocolState::Synchronizing {
            return;
        }
        // this is not the correct reply
        let Some(position) = self
            .sync_random_requests
            .iter()
            .position(|&request| request == body.random_reply)
        else {
            return;
        };
        self.sync_random_requests.remove(position);
        // the sync reply is good, so we send a sync request again until we have finished the required roundtrips. Then, we can conclude the syncing process.
        self.sync_remaining_roundtrips -= 1;
        if self.sync_remaining_roundtrips > 0 {
            // register an event
            let evt = Event::Synchronizing {
                total: NUM_SYNC_PACKETS,
                count: NUM_SYNC_PACKETS - self.sync_remaining_roundtrips,
            };
            self.event_queue.push_back(evt);
            // send another sync request
            self.send_sync_request();
        } else {
            // switch to running state
            self.state = ProtocolState::Running;
            // register an event
            self.event_queue.push_back(Event::Synchronized);
            // the remote endpoint is now "authorized"
            self.remote_magic = header.magic;
        }
    }

    fn on_input(&mut self, body: &Input) {
        if !body.disconnect_requested && body.peer_connect_status.len() != self.num_players {
            warn!(
                "Discarding input packet with {} connection statuses; expected {}",
                body.peer_connect_status.len(),
                self.num_players
            );
            return;
        }

        if !body.disconnect_requested {
            if let Some(status) = body
                .peer_connect_status
                .iter()
                .find(|status| status.last_frame < NULL_FRAME)
            {
                warn!(
                    "Discarding input packet with connection status last frame {} below NULL_FRAME",
                    status.last_frame
                );
                return;
            }
        }

        if body.start_frame < 0 {
            warn!(
                "Discarding input packet with invalid start frame {}",
                body.start_frame
            );
            return;
        }

        // A legitimate peer only has PENDING_OUTPUT_SIZE unacknowledged frames
        // in flight. Reject absurd jumps so a hostile peer cannot push the
        // session's frame counters far into the future.
        let max_start_frame = if self.last_recv_frame == NULL_FRAME {
            PENDING_OUTPUT_SIZE as Frame
        } else {
            self.last_recv_frame
                .saturating_add(PENDING_OUTPUT_SIZE as Frame)
        };
        if body.start_frame > max_start_frame {
            warn!(
                "Discarding input packet starting at frame {} (last received {}, limit {})",
                body.start_frame, self.last_recv_frame, max_start_frame
            );
            return;
        }

        // the peer encodes against the last input it knows we received, which directly precedes
        // the encoded inputs, or against the blank input if it hasn't heard an ack yet
        if body.base_frame != NULL_FRAME && body.base_frame != body.start_frame - 1 {
            warn!(
                "Discarding input packet starting at frame {} with invalid base frame {}",
                body.start_frame, body.base_frame
            );
            return;
        }
        let decode_frame = body.base_frame;

        // Validate and fully decode the packet before mutating any state (ack
        // bookkeeping or connection status), so a malformed packet is discarded
        // without side effects.
        let Some(decode_inp) = self.recv_inputs.get(&decode_frame) else {
            trace!(
                "Discarding input packet starting at frame {} without decode reference frame {} (last received frame {})",
                body.start_frame,
                decode_frame,
                self.last_recv_frame
            );
            return;
        };

        let recv_inputs = match decode(&decode_inp.bytes, &body.bytes) {
            Ok(inputs) => inputs,
            Err(e) => {
                warn!("Failed to decode input packet, discarding: {e}");
                return;
            }
        };

        // The sender keeps at most PENDING_OUTPUT_SIZE inputs in flight.
        // Reject packets that expand beyond that instead of processing an
        // arbitrarily large decoded stream.
        if recv_inputs.len() > PENDING_OUTPUT_SIZE {
            warn!(
                "Discarding input packet with {} decoded inputs; limit is {}",
                recv_inputs.len(),
                PENDING_OUTPUT_SIZE
            );
            return;
        }

        // Frame numbers are i32. Reject a packet whose decoded input count
        // would overflow past i32::MAX instead of panicking in the loop.
        let last_offset = i32::try_from(recv_inputs.len())
            .unwrap_or(i32::MAX)
            .saturating_sub(1);
        if body.start_frame.checked_add(last_offset).is_none() {
            warn!(
                "Discarding input packet starting at frame {} with {} decoded inputs: frame overflow",
                body.start_frame,
                recv_inputs.len()
            );
            return;
        }

        // Decode every new input before applying any of them: a malformed
        // trailing input must discard the whole packet instead of leaving a
        // partial prefix in recv_inputs without running the retention below.
        let mut decoded_inputs = Vec::with_capacity(recv_inputs.len());
        for (i, inp) in recv_inputs.into_iter().enumerate() {
            let inp_frame = body.start_frame + i as i32;
            // skip inputs that we don't need
            if inp_frame <= self.last_recv_frame {
                continue;
            }

            let input_data = InputBytes {
                frame: inp_frame,
                bytes: inp,
            };
            let player_inputs = match input_data.to_player_inputs::<T>(self.handles.len()) {
                Ok(inputs) => inputs,
                Err(e) => {
                    warn!("Discarding input packet for frame {inp_frame}: {e}");
                    return;
                }
            };
            decoded_inputs.push((input_data, player_inputs));
        }

        // The packet is valid; now apply its state changes.
        self.running_last_input_recv = Instant::now();

        // drop pending outputs until the ack frame
        self.pop_pending_output(body.ack_frame);

        // update the peer connection status
        if body.disconnect_requested {
            // if a disconnect is requested, disconnect now
            if self.state != ProtocolState::Disconnected && !self.disconnect_event_sent {
                self.event_queue.push_back(Event::Disconnected);
                self.disconnect_event_sent = true;
            }
        } else {
            // update the peer connection status
            for i in 0..self.peer_connect_status.len() {
                let incoming = body.peer_connect_status[i];
                let local = &mut self.peer_connect_status[i];
                if incoming.disconnected {
                    // A disconnect may be reported with an earlier cutoff than the
                    // one we have seen; adopt the lower cutoff and ignore stale
                    // connected statuses so blank inputs after it are classified
                    // as Disconnected consistently with the host.
                    if local.disconnected {
                        local.last_frame = std::cmp::min(local.last_frame, incoming.last_frame);
                    } else {
                        local.last_frame = incoming.last_frame;
                    }
                    local.disconnected = true;
                } else if !local.disconnected {
                    // Once disconnected, a stale connected status must not raise
                    // the cutoff or clear the disconnect.
                    local.last_frame = std::cmp::max(local.last_frame, incoming.last_frame);
                }
            }
        }

        for (input_data, player_inputs) in decoded_inputs {
            let inp_frame = input_data.frame;
            self.recv_inputs.insert(inp_frame, input_data);
            self.last_recv_frame = inp_frame;

            for (i, player_input) in player_inputs.into_iter().enumerate() {
                self.event_queue.push_back(Event::Input {
                    input: player_input,
                    player: self.handles[i],
                });
            }
        }

        // send an input ack
        self.send_input_ack();

        // the peer only moves its base frame forward, so older inputs are never needed again.
        // A well-behaved peer never has more than PENDING_OUTPUT_SIZE inputs pending, which
        // bounds what we keep even if it never advances its base frame. The blank input
        // (NULL_FRAME) is always kept: a peer that has not heard our first ack resends from
        // its first input encoded against the blank input, and that could happen after we
        // have received more than PENDING_OUTPUT_SIZE frames from it.
        let oldest_kept = std::cmp::max(
            body.base_frame,
            self.last_recv_frame
                .saturating_sub(PENDING_OUTPUT_SIZE as i32),
        );
        self.recv_inputs
            .retain(|&k, _| k == NULL_FRAME || k >= oldest_kept);
    }

    /// Upon receiving a `InputAck`, discard the oldest buffered input including the acked input.
    fn on_input_ack(&mut self, body: InputAck) {
        self.pop_pending_output(body.ack_frame);
    }

    /// Rewinds the last received input frame after the session could not store
    /// it, so the peer keeps the rejected input pending and retransmits it.
    /// Any queued acknowledgement is replaced with one for `last_accepted_frame`.
    pub(crate) fn rewind_input_recv(&mut self, last_accepted_frame: Frame) {
        if self.last_recv_frame <= last_accepted_frame {
            return;
        }
        self.last_recv_frame = last_accepted_frame;
        self.recv_inputs
            .retain(|&frame, _| frame == NULL_FRAME || frame <= last_accepted_frame);
        self.send_queue
            .retain(|msg| !matches!(msg.body, MessageBody::InputAck(_)));
        // Queued Input retries can also carry an acknowledgement. Lower those
        // too so a retry cannot acknowledge a frame the session rejected.
        for msg in &mut self.send_queue {
            if let MessageBody::Input(body) = &mut msg.body {
                body.ack_frame = body.ack_frame.min(last_accepted_frame);
            }
        }
        self.send_input_ack();
    }

    #[cfg(test)]
    pub(crate) fn last_received_frame(&self) -> Frame {
        self.last_recv_frame
    }

    #[cfg(test)]
    pub(crate) fn queued_input_acks(&self) -> Vec<Frame> {
        self.send_queue
            .iter()
            .filter_map(|msg| match &msg.body {
                MessageBody::InputAck(body) => Some(body.ack_frame),
                _ => None,
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn queued_checksum_reports(&self) -> Vec<(Frame, u128)> {
        self.send_queue
            .iter()
            .filter_map(|msg| match &msg.body {
                MessageBody::ChecksumReport(body) => Some((body.frame, body.checksum)),
                _ => None,
            })
            .collect()
    }

    /// Upon receiving a `QualityReport`, update network stats and reply with a `QualityReply`.
    fn on_quality_report(&mut self, body: &QualityReport) {
        self.remote_frame_advantage = i32::from(body.frame_advantage);
        let reply_body = QualityReply { pong: body.ping };
        self.queue_message(MessageBody::QualityReply(reply_body));
    }

    /// Upon receiving a `QualityReply`, update network stats.
    fn on_quality_reply(&mut self, body: &QualityReply) {
        let millis = millis_since_epoch();
        // Use saturating_sub: if the clock went backward (NTP step) or the
        // remote sent a tampered pong value, we get 0ms RTT rather than a panic.
        self.round_trip_time = millis.saturating_sub(body.pong);
    }

    /// Upon receiving a `ChecksumReport`, add it to the checksum history
    fn on_checksum_report(&mut self, body: &ChecksumReport) {
        let DesyncDetection::On { interval } = self.desync_detection else {
            // Mismatched configuration or a stray/hostile packet. Ignoring is
            // safer than a debug-build assertion panic in the network loop.
            warn!("Received checksum report while desync detection is off; ignoring");
            return;
        };

        if body.frame < 0 {
            warn!(
                "Ignoring checksum report for invalid negative frame {}",
                body.frame
            );
            return;
        }

        // UDP packets can be delayed or reordered. Once a newer report for a
        // frame has been accepted, ignore older reports from pre-rollback
        // history instead of overwriting the corrected checksum with a stale
        // one.
        if let Some(existing) = self.pending_checksums.get(&body.frame) {
            if body.sequence < existing.sequence {
                return;
            }
        }

        if self.pending_checksums.len() >= MAX_CHECKSUM_HISTORY_SIZE {
            // Use i64 and saturating arithmetic: `body.frame` is peer-controlled
            // and may be near i32::MIN, and `interval` may be large.
            let window = (MAX_CHECKSUM_HISTORY_SIZE as i64 - 1)
                .saturating_mul(i32::try_from(interval).unwrap_or(i32::MAX) as i64);
            let oldest_frame_to_keep = (body.frame as i64)
                .saturating_sub(window)
                .clamp(i32::MIN as i64, i32::MAX as i64)
                as i32;
            self.pending_checksums
                .retain(|&frame, _| frame >= oldest_frame_to_keep);
        }
        self.pending_checksums.insert(
            body.frame,
            PendingChecksum {
                checksum: body.checksum,
                sequence: body.sequence,
                status_digest: body.status_digest,
            },
        );

        // A hostile peer can send reports for distinct frames in a wide
        // interval window and grow this map without bound. Keep only the most
        // recent frames; a legitimate peer has at most the history window in
        // flight.
        while self.pending_checksums.len() > MAX_CHECKSUM_HISTORY_SIZE {
            let Some(oldest) = self.pending_checksums.keys().min().copied() else {
                break;
            };
            self.pending_checksums.remove(&oldest);
        }
    }

    pub(crate) fn send_checksum_report(
        &mut self,
        frame_to_send: Frame,
        checksum: u128,
        status_digest: u64,
    ) {
        let sequence = self.checksum_sequence.saturating_add(1);
        self.checksum_sequence = sequence;
        let body = ChecksumReport {
            frame: frame_to_send,
            checksum,
            sequence,
            status_digest,
        };
        self.queue_message(MessageBody::ChecksumReport(body));
    }

    /// Drops queued outgoing reports for frames after `frame`, because those
    /// states are about to be resimulated. Received reports are kept: the
    /// reporting peer's history may still be valid, and report version checks
    /// prevent stale reports from being compared against corrected state.
    pub(crate) fn invalidate_queued_checksum_reports_after(&mut self, frame: Frame) {
        self.send_queue.retain(|msg| {
            !matches!(
                &msg.body,
                MessageBody::ChecksumReport(body) if body.frame > frame
            )
        });
    }
}

#[cfg(test)]
mod protocol_tests {
    use super::*;
    use crate::network::compression::encode;
    use crate::PredictRepeatLast;
    use serde::{Deserialize, Serialize};
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    #[derive(Copy, Clone, PartialEq, Default, Serialize, Deserialize)]
    struct TestInput {
        inp: u8,
    }

    struct TestConfig;

    impl Config for TestConfig {
        type Input = TestInput;
        type InputPredictor = PredictRepeatLast;
        type State = ();
        type Address = SocketAddr;
    }

    /// A Copy input with a deliberately fallible, allocating deserializer, used
    /// to verify that a truncated player slice with a hostile length prefix is
    /// rejected.
    #[derive(Copy, Clone, PartialEq, Default)]
    struct AllocInput(u8);

    impl Serialize for AllocInput {
        fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
        where
            S: serde::Serializer,
        {
            serializer.serialize_u8(self.0)
        }
    }

    impl<'de> Deserialize<'de> for AllocInput {
        fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
        where
            D: serde::Deserializer<'de>,
        {
            let bytes = Vec::<u8>::deserialize(deserializer)?;
            Ok(Self(bytes.first().copied().unwrap_or(0)))
        }
    }

    struct AllocConfig;

    impl Config for AllocConfig {
        type Input = AllocInput;
        type InputPredictor = PredictRepeatLast;
        type State = ();
        type Address = SocketAddr;
    }

    fn localhost(port: u16) -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
    }

    fn running_protocol(handles: Vec<PlayerHandle>, num_players: usize) -> UdpProtocol<TestConfig> {
        let mut protocol = UdpProtocol::new(
            handles,
            localhost(9000),
            num_players,
            1,
            Duration::from_millis(2000),
            Duration::from_millis(500),
            60,
            DesyncDetection::Off,
        );
        protocol.state = ProtocolState::Running;
        protocol
    }

    fn input_message(body: Input) -> Message {
        Message {
            header: MessageHeader { magic: 0 },
            body: MessageBody::Input(body),
        }
    }

    fn checksum_message(frame: Frame, checksum: u128) -> Message {
        checksum_message_with_version(frame, checksum, 1, 0)
    }

    fn checksum_message_with_version(
        frame: Frame,
        checksum: u128,
        sequence: u64,
        status_digest: u64,
    ) -> Message {
        Message {
            header: MessageHeader { magic: 0 },
            body: MessageBody::ChecksumReport(ChecksumReport {
                frame,
                checksum,
                sequence,
                status_digest,
            }),
        }
    }

    fn pending_checksum(checksum: u128, sequence: u64, status_digest: u64) -> PendingChecksum {
        PendingChecksum {
            checksum,
            sequence,
            status_digest,
        }
    }

    #[test]
    fn checksum_report_while_detection_is_off_is_ignored() {
        let mut protocol = running_protocol(vec![0], 1);
        protocol.handle_message(&checksum_message(1, 0));
        assert!(protocol.pending_checksums.is_empty());
    }

    #[test]
    fn checksum_report_with_extreme_interval_does_not_overflow() {
        let mut protocol = running_protocol(vec![0], 1);
        protocol.desync_detection = DesyncDetection::On { interval: u32::MAX };
        for frame in 0..MAX_CHECKSUM_HISTORY_SIZE as Frame {
            protocol
                .pending_checksums
                .insert(frame, pending_checksum(0, 0, 0));
        }
        protocol.handle_message(&checksum_message(0, 0));
        assert!(protocol.pending_checksums.contains_key(&0));
    }

    #[test]
    fn pending_checksums_stay_bounded() {
        let mut protocol = running_protocol(vec![0], 1);
        protocol.desync_detection = DesyncDetection::On { interval: u32::MAX };
        for frame in 0..1000 {
            protocol.handle_message(&checksum_message(frame, 0));
        }
        assert_eq!(protocol.pending_checksums.len(), MAX_CHECKSUM_HISTORY_SIZE);
        assert!(protocol.pending_checksums.contains_key(&999));
        assert!(!protocol.pending_checksums.contains_key(&0));
    }

    #[test]
    fn checksum_report_for_negative_frame_is_ignored() {
        let mut protocol = running_protocol(vec![0], 1);
        protocol.desync_detection = DesyncDetection::On { interval: 1 };
        protocol.handle_message(&checksum_message(NULL_FRAME, 0));
        assert!(protocol.pending_checksums.is_empty());
    }

    #[test]
    fn invalidating_queued_checksum_reports_after_rollback_keeps_received_reports() {
        let mut protocol = running_protocol(vec![0], 1);
        protocol.desync_detection = DesyncDetection::On { interval: 1 };
        protocol
            .pending_checksums
            .insert(4, pending_checksum(44, 1, 0));
        protocol
            .pending_checksums
            .insert(5, pending_checksum(55, 1, 0));
        protocol
            .pending_checksums
            .insert(6, pending_checksum(66, 1, 0));
        protocol.send_checksum_report(4, 444, 0);
        protocol.send_checksum_report(5, 555, 0);
        protocol.send_checksum_report(6, 666, 0);

        protocol.invalidate_queued_checksum_reports_after(4);

        assert_eq!(
            protocol.pending_checksums.get(&4).map(|p| p.checksum),
            Some(44)
        );
        assert_eq!(
            protocol.pending_checksums.get(&5).map(|p| p.checksum),
            Some(55)
        );
        assert_eq!(
            protocol.pending_checksums.get(&6).map(|p| p.checksum),
            Some(66)
        );
        assert_eq!(protocol.queued_checksum_reports(), vec![(4, 444)]);
    }

    #[test]
    fn delayed_older_checksum_report_is_ignored() {
        let mut protocol = running_protocol(vec![0], 1);
        protocol.desync_detection = DesyncDetection::On { interval: 1 };
        protocol.handle_message(&checksum_message_with_version(6, 222, 2, 7));
        protocol.handle_message(&checksum_message_with_version(6, 111, 1, 7));

        assert_eq!(
            protocol.pending_checksums.get(&6).map(|p| p.checksum),
            Some(222)
        );
        assert_eq!(
            protocol.pending_checksums.get(&6).map(|p| p.sequence),
            Some(2)
        );
    }

    #[test]
    fn extreme_round_trip_time_does_not_overflow_frame_advantage() {
        let mut protocol = running_protocol(vec![0], 1);
        protocol.last_recv_frame = 1;
        protocol.round_trip_time = u128::MAX;
        protocol.update_local_frame_advantage(0);
        assert!(protocol.local_frame_advantage > 0);
        assert!(protocol.local_frame_advantage < i32::MAX);
    }

    #[test]
    fn per_player_input_decode_rejects_hostile_length_prefix() {
        let input = InputBytes {
            frame: 0,
            // A Vec length prefix of u64::MAX with no payload.
            bytes: u64::MAX.to_le_bytes().to_vec(),
        };
        assert!(input.to_player_inputs::<AllocConfig>(1).is_err());
    }

    #[test]
    fn pending_output_stops_at_the_receiver_window() {
        let mut protocol = running_protocol(vec![0], 1);
        let status = vec![ConnectionStatus::default()];
        for frame in 0..PENDING_OUTPUT_SIZE as Frame + 5 {
            protocol.send_input_bytes(
                InputBytes {
                    frame,
                    bytes: test_input(frame as u8),
                },
                &status,
            );
        }

        assert_eq!(protocol.pending_output_len(), PENDING_OUTPUT_SIZE);
        assert_eq!(
            protocol
                .event_queue
                .iter()
                .filter(|event| matches!(event, Event::Disconnected))
                .count(),
            1
        );

        // The largest packet the sender queued must still be accepted by the
        // receiver's decoded-input limit.
        let input = match protocol.send_queue.back().map(|msg| &msg.body) {
            Some(MessageBody::Input(input)) => input,
            other => panic!("expected an input message, got {other:?}"),
        };
        let blank = InputBytes::zeroed::<TestConfig>(1).bytes;
        let decoded = decode(&blank, &input.bytes).expect("decode pending packet");
        assert_eq!(decoded.len(), PENDING_OUTPUT_SIZE);
    }

    #[test]
    fn oversized_decoded_input_stream_is_dropped() {
        let mut protocol = running_protocol(vec![0], 1);
        let blank = blank_input(&protocol);
        let inputs: Vec<Vec<u8>> = (0..129).map(test_input).collect();
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 1],
            disconnect_requested: false,
            start_frame: 0,
            ack_frame: NULL_FRAME,
            base_frame: NULL_FRAME,
            bytes: encode(&blank, inputs.iter()),
        });

        protocol.handle_message(&msg);

        assert_eq!(protocol.last_recv_frame, NULL_FRAME);
        assert!(protocol.event_queue.is_empty());
    }

    #[test]
    fn sync_requests_stay_bounded_while_waiting_for_a_peer() {
        let mut protocol = UdpProtocol::<TestConfig>::new(
            vec![0],
            localhost(9000),
            1,
            1,
            Duration::from_millis(2000),
            Duration::from_millis(500),
            60,
            DesyncDetection::Off,
        );
        protocol.synchronize();

        for _ in 0..(MAX_SYNC_REQUESTS * 4) {
            protocol.send_sync_request();
        }

        assert_eq!(protocol.sync_random_requests.len(), MAX_SYNC_REQUESTS);
        let sent = *protocol.sync_random_requests.front().unwrap();
        let reply = Message {
            header: MessageHeader { magic: 0 },
            body: MessageBody::SyncReply(SyncReply { random_reply: sent }),
        };
        protocol.handle_message(&reply);
        assert_eq!(protocol.sync_remaining_roundtrips, NUM_SYNC_PACKETS - 1);
    }

    #[test]
    fn huge_disconnect_timeouts_do_not_panic() {
        let mut protocol = running_protocol(vec![0], 1);
        protocol.disconnect_timeout = Duration::MAX;
        protocol.disconnect_notify_start = Duration::MAX;
        protocol.last_recv_time = Instant::now();
        let events: Vec<_> = protocol.poll(&[ConnectionStatus::default()]).collect();
        assert!(events.is_empty());
    }

    #[test]
    fn network_stats_survive_a_backward_clock() {
        let mut protocol = running_protocol(vec![0], 1);
        protocol.stats_start_time = u128::MAX;
        assert!(matches!(
            protocol.network_stats(),
            Err(GgrsError::NotEnoughData)
        ));
    }

    #[test]
    fn malformed_messages_do_not_panic() {
        use std::panic::{catch_unwind, AssertUnwindSafe};

        let mut state = 0x1234_5678u64;
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state
        };
        let mut valid_input_cases = 0;
        let mut malformed_input_cases = 0;
        for case in 0..2000 {
            let mut protocol = running_protocol(vec![0], 1);
            let bytes: Vec<u8> = (0..(next() % 32)).map(|_| next() as u8).collect();
            // Cycle variants independently of the payload generator so every
            // message kind, including Input, reaches its handler.
            let mut valid_input_frame = None;
            let body = match case % 8 {
                0 => {
                    let start_frame = (next() % (PENDING_OUTPUT_SIZE as u64 + 1)) as Frame;
                    let base_frame = if start_frame > 0 && next() % 2 == 0 {
                        start_frame - 1
                    } else {
                        NULL_FRAME
                    };
                    let reference = if base_frame == NULL_FRAME {
                        blank_input(&protocol)
                    } else {
                        let reference = test_input((next() % 256) as u8);
                        protocol.recv_inputs.insert(
                            base_frame,
                            InputBytes {
                                frame: base_frame,
                                bytes: reference.clone(),
                            },
                        );
                        reference
                    };
                    // The lowest bit of the generator alternates on every call,
                    // so draw the payload kind from the case group instead.
                    let valid = (case / 8) % 2 == 0;
                    let payload = if valid {
                        valid_input_frame = Some(start_frame);
                        encode(&reference, [test_input(next() as u8)].iter())
                    } else {
                        malformed_input_cases += 1;
                        bytes
                    };
                    MessageBody::Input(Input {
                        peer_connect_status: vec![ConnectionStatus::default(); 1],
                        disconnect_requested: false,
                        start_frame,
                        ack_frame: next() as i32,
                        base_frame,
                        bytes: payload,
                    })
                }
                1 => MessageBody::InputAck(InputAck {
                    ack_frame: next() as i32,
                }),
                2 => MessageBody::QualityReport(QualityReport {
                    frame_advantage: next() as i16,
                    ping: next() as u128,
                }),
                3 => MessageBody::QualityReply(QualityReply {
                    pong: next() as u128,
                }),
                4 => MessageBody::ChecksumReport(ChecksumReport {
                    frame: next() as i32,
                    checksum: next() as u128,
                    sequence: next(),
                    status_digest: next(),
                }),
                5 => MessageBody::SyncRequest(SyncRequest {
                    random_request: next() as u32,
                }),
                6 => MessageBody::SyncReply(SyncReply {
                    random_reply: next() as u32,
                }),
                _ => MessageBody::KeepAlive,
            };
            let message = Message {
                header: MessageHeader { magic: 0 },
                body,
            };
            let result = catch_unwind(AssertUnwindSafe(|| protocol.handle_message(&message)));
            assert!(result.is_ok(), "malformed message panicked: {message:?}");
            if let Some(frame) = valid_input_frame {
                assert_eq!(protocol.last_recv_frame, frame);
                valid_input_cases += 1;
            }
        }
        assert!(valid_input_cases > 0);
        assert!(malformed_input_cases > 0);
    }

    #[test]
    fn input_packet_with_short_connection_status_is_dropped() {
        let mut protocol = running_protocol(vec![0], 2);
        let msg = input_message(Input {
            peer_connect_status: Vec::new(),
            disconnect_requested: false,
            start_frame: 0,
            ack_frame: NULL_FRAME,
            base_frame: NULL_FRAME,
            bytes: Vec::new(),
        });

        protocol.handle_message(&msg);

        assert_eq!(protocol.last_recv_frame, NULL_FRAME);
        assert!(protocol.event_queue.is_empty());
    }

    #[test]
    fn input_packet_without_reference_frame_is_ignored() {
        let mut protocol = running_protocol(vec![0], 2);
        let frame_zero = bincode::serialize(&TestInput { inp: 7 }).unwrap();
        protocol.recv_inputs.insert(
            0,
            InputBytes {
                frame: 0,
                bytes: frame_zero,
            },
        );
        protocol.last_recv_frame = 0;
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 2],
            disconnect_requested: false,
            start_frame: 2,
            ack_frame: NULL_FRAME,
            base_frame: 1,
            bytes: Vec::new(),
        });

        protocol.handle_message(&msg);

        assert!(!protocol.recv_inputs.contains_key(&2));
        assert!(protocol.event_queue.is_empty());
    }

    fn blank_input(protocol: &UdpProtocol<TestConfig>) -> Vec<u8> {
        protocol.recv_inputs[&NULL_FRAME].bytes.clone()
    }

    fn test_input(inp: u8) -> Vec<u8> {
        bincode::serialize(&TestInput { inp }).unwrap()
    }

    fn pseudo_random_bytes(seed: u64, len: usize) -> Vec<u8> {
        let mut state = seed;
        (0..len)
            .map(|_| {
                state = state
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                (state >> 33) as u8
            })
            .collect()
    }

    #[test]
    fn resent_first_inputs_are_accepted() {
        // Until the sender hears our first ack, it resends everything from its first input, still
        // encoded against the blank input. With input delay, its first input is not frame 0.
        let mut protocol = running_protocol(vec![0], 1);
        let blank = blank_input(&protocol);
        let inputs: Vec<Vec<u8>> = (0..3).map(test_input).collect();
        for n in 1..=3 {
            let msg = input_message(Input {
                peer_connect_status: vec![ConnectionStatus::default(); 1],
                disconnect_requested: false,
                start_frame: 2, // as if input_delay = 2
                ack_frame: NULL_FRAME,
                base_frame: NULL_FRAME,
                bytes: encode(&blank, inputs[..n].iter()),
            });
            protocol.handle_message(&msg);
            assert_eq!(protocol.last_recv_frame, 1 + n as Frame);
            // each new frame is reported once, resent ones are skipped
            assert_eq!(protocol.event_queue.len(), n);
        }
    }

    #[test]
    fn inputs_encoded_against_an_old_ack_are_accepted() {
        // The sender encodes against the last input we acked that it has heard about, which is a
        // round trip old. On a slow connection that is many frames back.
        let mut protocol = running_protocol(vec![0], 1);
        let mut previous = blank_input(&protocol);
        for frame in 0..=20 {
            let input = test_input(frame as u8);
            let msg = input_message(Input {
                peer_connect_status: vec![ConnectionStatus::default(); 1],
                disconnect_requested: false,
                start_frame: frame,
                ack_frame: NULL_FRAME,
                base_frame: frame - 1,
                bytes: encode(&previous, [&input].into_iter()),
            });
            protocol.handle_message(&msg);
            previous = input;
        }

        // the sender last heard our ack for frame 20, and keeps sending everything after it
        let inputs: Vec<Vec<u8>> = (21..=41).map(test_input).collect();
        for n in 1..=inputs.len() {
            let msg = input_message(Input {
                peer_connect_status: vec![ConnectionStatus::default(); 1],
                disconnect_requested: false,
                start_frame: 21,
                ack_frame: NULL_FRAME,
                base_frame: 20,
                bytes: encode(&test_input(20), inputs[..n].iter()),
            });
            protocol.handle_message(&msg);
        }
        assert_eq!(protocol.last_recv_frame, 41);
        // inputs before the sender's base frame are no longer needed, except
        // the blank reference kept for peers that have not heard an ack yet
        assert!(protocol.recv_inputs.contains_key(&NULL_FRAME));
        assert_eq!(
            protocol
                .recv_inputs
                .keys()
                .copied()
                .filter(|&k| k != NULL_FRAME)
                .min(),
            Some(20)
        );
    }

    #[test]
    fn input_packet_with_invalid_base_frame_is_dropped() {
        let mut protocol = running_protocol(vec![0], 1);
        let blank = blank_input(&protocol);
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 1],
            disconnect_requested: false,
            start_frame: 2,
            ack_frame: NULL_FRAME,
            base_frame: 0,
            bytes: encode(&blank, [test_input(1)].iter()),
        });

        protocol.handle_message(&msg);

        assert_eq!(protocol.last_recv_frame, NULL_FRAME);
        assert!(protocol.event_queue.is_empty());
    }

    #[test]
    fn malformed_input_packet_does_not_advance_ack_or_connection_status() {
        let mut protocol = running_protocol(vec![0], 1);
        protocol.send_input_bytes(
            InputBytes {
                frame: 0,
                bytes: test_input(0),
            },
            &[ConnectionStatus::default()],
        );
        assert_eq!(protocol.pending_output_len(), 1);

        let blank = blank_input(&protocol);
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus {
                disconnected: true,
                last_frame: 99,
            }],
            disconnect_requested: false,
            start_frame: 2,
            ack_frame: 0,
            base_frame: 0,
            bytes: encode(&blank, [test_input(1)].iter()),
        });

        protocol.handle_message(&msg);

        assert_eq!(protocol.pending_output_len(), 1);
        assert_eq!(protocol.last_acked_input.frame, NULL_FRAME);
        let status = protocol.peer_connect_status(0);
        assert!(!status.disconnected);
        assert_eq!(status.last_frame, NULL_FRAME);

        // A packet with a valid base frame that reaches decoding but contains
        // an empty encoded player input must also leave the protocol unchanged.
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus {
                disconnected: true,
                last_frame: 99,
            }],
            disconnect_requested: false,
            start_frame: 0,
            ack_frame: 0,
            base_frame: NULL_FRAME,
            bytes: encode(&blank, [Vec::new()].iter()),
        });

        protocol.handle_message(&msg);

        assert_eq!(protocol.pending_output_len(), 1);
        assert_eq!(protocol.last_acked_input.frame, NULL_FRAME);
        let status = protocol.peer_connect_status(0);
        assert!(!status.disconnected);
        assert_eq!(status.last_frame, NULL_FRAME);
    }

    #[test]
    fn input_packet_jumping_far_ahead_is_dropped() {
        let mut protocol = running_protocol(vec![0], 1);
        let blank = blank_input(&protocol);
        protocol.recv_inputs.insert(
            0,
            InputBytes {
                frame: 0,
                bytes: blank.clone(),
            },
        );
        protocol.last_recv_frame = 0;

        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 1],
            disconnect_requested: false,
            start_frame: 100_000,
            ack_frame: NULL_FRAME,
            base_frame: 0,
            bytes: encode(&blank, [test_input(1)].iter()),
        });

        protocol.handle_message(&msg);

        assert_eq!(protocol.last_recv_frame, 0);
        assert!(protocol.event_queue.is_empty());
    }

    #[test]
    fn input_packet_that_overflows_frame_number_is_dropped() {
        let mut protocol = running_protocol(vec![0], 1);
        let blank = blank_input(&protocol);
        let base_frame = i32::MAX - 1;
        protocol.recv_inputs.insert(
            base_frame,
            InputBytes {
                frame: base_frame,
                bytes: blank.clone(),
            },
        );
        protocol.last_recv_frame = base_frame;

        let inputs: Vec<Vec<u8>> = (0..2).map(test_input).collect();
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 1],
            disconnect_requested: false,
            start_frame: i32::MAX,
            ack_frame: NULL_FRAME,
            base_frame,
            bytes: encode(&blank, inputs.iter()),
        });

        protocol.handle_message(&msg);

        assert_eq!(protocol.last_recv_frame, base_frame);
        assert!(protocol.event_queue.is_empty());
    }

    #[test]
    fn input_packet_with_malformed_trailing_input_is_fully_discarded() {
        let mut protocol = running_protocol(vec![0, 1], 2);
        let blank = blank_input(&protocol);
        let valid = vec![0_u8, 1_u8];
        let malformed = vec![0_u8]; // not divisible by two players
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 2],
            disconnect_requested: false,
            start_frame: 0,
            ack_frame: NULL_FRAME,
            base_frame: NULL_FRAME,
            bytes: encode(&blank, [valid, malformed].iter()),
        });

        protocol.handle_message(&msg);

        assert_eq!(protocol.last_recv_frame, NULL_FRAME);
        assert!(protocol.event_queue.is_empty());
        // Only the blank reference input for NULL_FRAME remains.
        assert_eq!(protocol.recv_inputs.len(), 1);
    }

    #[test]
    fn input_packet_with_trailing_bytes_is_dropped() {
        let mut protocol = running_protocol(vec![0], 1);
        let blank = blank_input(&protocol);
        // One valid input byte followed by padding that must not be retained as
        // a decode reference for later packets.
        let padded = vec![7_u8, 9_u8, 9_u8];
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 1],
            disconnect_requested: false,
            start_frame: 0,
            ack_frame: NULL_FRAME,
            base_frame: NULL_FRAME,
            bytes: encode(&blank, [padded].iter()),
        });

        protocol.handle_message(&msg);

        assert_eq!(protocol.last_recv_frame, NULL_FRAME);
        assert!(protocol.event_queue.is_empty());
        assert_eq!(protocol.recv_inputs.len(), 1);
    }

    #[test]
    fn pending_output_encodes_only_the_prefix_that_decodes_under_the_limit() {
        let mut protocol = running_protocol(vec![0], 1);
        let status = vec![ConnectionStatus::default()];
        // Alternating all-zero and all-255 inputs keep the delta-encoded
        // stream compressible so only the decoded-size limit is exercised.
        let frame_input = |frame: Frame| vec![if frame % 2 == 0 { 0 } else { 255 }; 20_000];
        for frame in 0..64 {
            protocol.send_input_bytes(
                InputBytes {
                    frame,
                    bytes: frame_input(frame),
                },
                &status,
            );
        }
        assert_eq!(protocol.pending_output_len(), 64);

        let first_len = 52;
        let input = match protocol.send_queue.back().map(|msg| &msg.body) {
            Some(MessageBody::Input(input)) => input,
            other => panic!("expected an input message, got {other:?}"),
        };
        assert_eq!(input.start_frame, 0);
        let blank = InputBytes::zeroed::<TestConfig>(1).bytes;
        let decoded = decode(&blank, &input.bytes).expect("decode bounded prefix");
        assert_eq!(decoded.len(), first_len);
        assert!(decoded
            .iter()
            .enumerate()
            .all(|(i, input)| input == &frame_input(i as Frame)));

        // Acknowledging the prefix leaves the rest pending; the next resend is
        // encoded against the acknowledged frame that the receiver retains.
        let ack_frame = first_len as Frame - 1;
        protocol.on_input_ack(InputAck { ack_frame });
        assert_eq!(protocol.pending_output_len(), 64 - first_len);
        protocol.send_pending_output(&status);
        let input = match protocol.send_queue.back().map(|msg| &msg.body) {
            Some(MessageBody::Input(input)) => input,
            other => panic!("expected an input message, got {other:?}"),
        };
        assert_eq!(input.start_frame, first_len as Frame);
        let reference = frame_input(ack_frame);
        let decoded = decode(&reference, &input.bytes).expect("decode remaining inputs");
        assert_eq!(decoded.len(), 64 - first_len);
        assert!(decoded
            .iter()
            .enumerate()
            .all(|(i, input)| input == &frame_input((first_len + i) as Frame)));
    }

    #[test]
    fn pending_output_fits_the_socket_receive_buffer() {
        let mut protocol = running_protocol(vec![0], 1);
        let status = vec![ConnectionStatus::default()];
        let inputs: Vec<Vec<u8>> = (0..64)
            .map(|frame| pseudo_random_bytes(0x9e37_79b9_7f4a_7c15 ^ frame, 80))
            .collect();
        for (frame, bytes) in inputs.iter().enumerate() {
            protocol.send_input_bytes(
                InputBytes {
                    frame: frame as Frame,
                    bytes: bytes.clone(),
                },
                &status,
            );
        }
        assert_eq!(protocol.pending_output_len(), 64);

        let msg = protocol
            .send_queue
            .back()
            .expect("queued input message after sends");
        assert!(bincode::serialize(msg).unwrap().len() <= RECV_BUFFER_SIZE);
        assert!(bincode::serialized_size(msg).unwrap() <= RECV_BUFFER_SIZE as u64);
        let input = match &msg.body {
            MessageBody::Input(input) => input,
            other => panic!("expected an input message, got {other:?}"),
        };
        let blank = InputBytes::zeroed::<TestConfig>(1).bytes;
        let decoded = decode(&blank, &input.bytes).expect("decode bounded prefix");
        assert!(!decoded.is_empty());
        assert!(decoded.len() < inputs.len());
        assert_eq!(decoded, inputs[..decoded.len()]);

        // Acknowledging the prefix leaves the rest pending; the next batch must
        // also fit in the socket receive buffer and decode against the acked input.
        let acked_count = decoded.len();
        protocol.on_input_ack(InputAck {
            ack_frame: acked_count as Frame - 1,
        });
        assert_eq!(protocol.pending_output_len(), 64 - acked_count);
        protocol.send_pending_output(&status);
        let msg = protocol
            .send_queue
            .back()
            .expect("queued retry input message");
        assert!(bincode::serialize(msg).unwrap().len() <= RECV_BUFFER_SIZE);
        assert!(bincode::serialized_size(msg).unwrap() <= RECV_BUFFER_SIZE as u64);
        let input = match &msg.body {
            MessageBody::Input(input) => input,
            other => panic!("expected an input message, got {other:?}"),
        };
        let reference = &inputs[acked_count - 1];
        let decoded_next = decode(reference, &input.bytes).expect("decode remaining prefix");
        assert!(!decoded_next.is_empty());
        assert_eq!(
            decoded_next,
            inputs[acked_count..acked_count + decoded_next.len()]
        );
    }

    #[test]
    fn single_input_over_socket_receive_buffer_is_still_sent() {
        let mut protocol = running_protocol(vec![0], 1);
        let status = vec![ConnectionStatus::default()];
        let bytes = pseudo_random_bytes(0x1234_5678_9abc_def0, 5000);
        protocol.send_input_bytes(
            InputBytes {
                frame: 0,
                bytes: bytes.clone(),
            },
            &status,
        );

        assert_eq!(protocol.pending_output_len(), 1);
        let msg = protocol
            .send_queue
            .back()
            .expect("queued input message for oversized single input");
        assert!(bincode::serialize(msg).unwrap().len() > RECV_BUFFER_SIZE);
        let input = match &msg.body {
            MessageBody::Input(input) => input,
            other => panic!("expected an input message, got {other:?}"),
        };
        let blank = InputBytes::zeroed::<TestConfig>(1).bytes;
        let decoded = decode(&blank, &input.bytes).expect("decode single input");
        assert_eq!(decoded, vec![bytes]);
    }

    #[test]
    fn single_input_over_decoded_limit_is_not_queued() {
        let mut protocol = running_protocol(vec![0], 1);
        let status = vec![ConnectionStatus::default()];
        protocol.send_input_bytes(
            InputBytes {
                frame: 0,
                bytes: vec![0u8; MAX_DECODED_INPUT_BYTES],
            },
            &status,
        );
        protocol.send_input_bytes(
            InputBytes {
                frame: 0,
                bytes: vec![0u8; MAX_DECODED_INPUT_BYTES],
            },
            &status,
        );

        assert_eq!(protocol.pending_output_len(), 0);
        assert!(!protocol
            .send_queue
            .iter()
            .any(|msg| matches!(msg.body, MessageBody::Input(_))));
        assert_eq!(
            protocol
                .event_queue
                .iter()
                .filter(|event| matches!(event, Event::Disconnected))
                .count(),
            1
        );
    }

    #[test]
    fn rewinding_received_inputs_replaces_the_ack_and_keeps_a_valid_reference() {
        let mut protocol = running_protocol(vec![0], 1);
        let blank = blank_input(&protocol);
        let inputs: Vec<Vec<u8>> = (0..4).map(test_input).collect();
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 1],
            disconnect_requested: false,
            start_frame: 0,
            ack_frame: NULL_FRAME,
            base_frame: NULL_FRAME,
            bytes: encode(&blank, inputs.iter()),
        });
        protocol.handle_message(&msg);
        assert_eq!(protocol.last_recv_frame, 3);
        assert_eq!(protocol.queued_input_acks(), vec![3]);

        let queued_payload = encode(&inputs[1], inputs[2..].iter());
        protocol.queue_message(MessageBody::Input(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 1],
            disconnect_requested: false,
            start_frame: 2,
            ack_frame: 3,
            base_frame: 1,
            bytes: queued_payload.clone(),
        }));
        protocol.rewind_input_recv(1);
        assert_eq!(protocol.last_recv_frame, 1);
        assert!(protocol.recv_inputs.contains_key(&NULL_FRAME));
        assert!(protocol.recv_inputs.contains_key(&0));
        assert!(protocol.recv_inputs.contains_key(&1));
        assert!(!protocol.recv_inputs.contains_key(&2));
        assert!(!protocol.recv_inputs.contains_key(&3));
        assert_eq!(protocol.queued_input_acks(), vec![1]);
        let queued_input = protocol
            .send_queue
            .iter()
            .find_map(|msg| match &msg.body {
                MessageBody::Input(body) => Some(body),
                _ => None,
            })
            .expect("queued retry input");
        assert_eq!(queued_input.ack_frame, 1);
        assert_eq!(queued_input.base_frame, 1);
        assert_eq!(queued_input.bytes, queued_payload);

        // The peer resends the rejected tail encoded against the accepted base.
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 1],
            disconnect_requested: false,
            start_frame: 2,
            ack_frame: NULL_FRAME,
            base_frame: 1,
            bytes: encode(&inputs[1], inputs[2..].iter()),
        });
        protocol.handle_message(&msg);
        assert_eq!(protocol.last_recv_frame, 3);
    }

    #[test]
    fn blank_reference_input_is_kept_for_peers_that_have_not_acked() {
        // With input delay, the peer's first input can be far above frame 0.
        // Once we have received inputs up to frame 128 while the peer still
        // encodes against the blank input (it has not heard our ack), the
        // retention window must not drop the blank reference, or every later
        // packet from that peer is undecodable even though it contains new
        // frames.
        let mut protocol = running_protocol(vec![0], 1);
        let blank = blank_input(&protocol);
        let first_frame = 100;
        let inputs: Vec<Vec<u8>> = (0..29).map(test_input).collect(); // frames 100..=128
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 1],
            disconnect_requested: false,
            start_frame: first_frame,
            ack_frame: NULL_FRAME,
            base_frame: NULL_FRAME,
            bytes: encode(&blank, inputs.iter()),
        });
        protocol.handle_message(&msg);
        assert_eq!(protocol.last_recv_frame, 128);
        assert!(protocol.recv_inputs.contains_key(&NULL_FRAME));

        // The peer missed our ack, adds frame 129, and resends from its first
        // input encoded against the blank input.
        let inputs: Vec<Vec<u8>> = (0..30).map(test_input).collect(); // frames 100..=129
        let resend = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 1],
            disconnect_requested: false,
            start_frame: first_frame,
            ack_frame: NULL_FRAME,
            base_frame: NULL_FRAME,
            bytes: encode(&blank, inputs.iter()),
        });
        protocol.handle_message(&resend);
        assert_eq!(protocol.last_recv_frame, 129);
    }

    #[test]
    fn connection_status_frame_below_null_frame_is_rejected_before_side_effects() {
        let mut protocol = running_protocol(vec![0], 1);
        let blank = blank_input(&protocol);
        protocol.peer_connect_status[0] = ConnectionStatus {
            disconnected: false,
            last_frame: 5,
        };
        protocol.send_input_bytes(
            InputBytes {
                frame: 0,
                bytes: test_input(0),
            },
            &[ConnectionStatus::default()],
        );
        assert_eq!(protocol.pending_output_len(), 1);

        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus {
                disconnected: true,
                last_frame: NULL_FRAME - 1,
            }],
            disconnect_requested: false,
            start_frame: 0,
            ack_frame: 0,
            base_frame: NULL_FRAME,
            bytes: encode(&blank, [test_input(1)].iter()),
        });
        protocol.handle_message(&msg);

        // The invalid cutoff discards the whole packet before any ack, status
        // or input update.
        assert_eq!(protocol.pending_output_len(), 1);
        assert_eq!(protocol.last_acked_input.frame, NULL_FRAME);
        assert_eq!(protocol.last_recv_frame, NULL_FRAME);
        let status = protocol.peer_connect_status(0);
        assert!(!status.disconnected);
        assert_eq!(status.last_frame, 5);

        // The NULL_FRAME sentinel itself and valid lower cutoffs are accepted.
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus {
                disconnected: true,
                last_frame: NULL_FRAME,
            }],
            disconnect_requested: false,
            start_frame: 0,
            ack_frame: 0,
            base_frame: NULL_FRAME,
            bytes: encode(&blank, [test_input(1)].iter()),
        });
        protocol.handle_message(&msg);
        let status = protocol.peer_connect_status(0);
        assert!(status.disconnected);
        assert_eq!(status.last_frame, NULL_FRAME);
        assert_eq!(protocol.last_recv_frame, 0);
        assert_eq!(protocol.pending_output_len(), 0);
    }

    #[test]
    fn disconnect_status_adopts_lower_cutoff_and_stays_disconnected() {
        let mut protocol = running_protocol(vec![0], 1);
        let blank = blank_input(&protocol);
        protocol.peer_connect_status[0] = ConnectionStatus {
            disconnected: false,
            last_frame: 10,
        };
        let status_message = |status: ConnectionStatus| {
            input_message(Input {
                peer_connect_status: vec![status],
                disconnect_requested: false,
                start_frame: 0,
                ack_frame: NULL_FRAME,
                base_frame: NULL_FRAME,
                bytes: encode(&blank, [test_input(0)].iter()),
            })
        };

        protocol.handle_message(&status_message(ConnectionStatus {
            disconnected: true,
            last_frame: 5,
        }));
        let status = protocol.peer_connect_status(0);
        assert!(status.disconnected);
        assert_eq!(status.last_frame, 5);

        // A stale connected status must not clear the disconnect or raise the cutoff.
        protocol.handle_message(&status_message(ConnectionStatus {
            disconnected: false,
            last_frame: 10,
        }));
        let status = protocol.peer_connect_status(0);
        assert!(status.disconnected);
        assert_eq!(status.last_frame, 5);

        // A newer disconnect with a higher cutoff keeps the lower cutoff.
        protocol.handle_message(&status_message(ConnectionStatus {
            disconnected: true,
            last_frame: 8,
        }));
        let status = protocol.peer_connect_status(0);
        assert!(status.disconnected);
        assert_eq!(status.last_frame, 5);
    }

    #[test]
    fn input_packet_with_wrong_player_byte_shape_is_dropped() {
        let mut protocol = running_protocol(vec![0, 1], 2);
        let blank = blank_input(&protocol);
        let decoded_inputs = [vec![1_u8]];
        let encoded = encode(&blank, decoded_inputs.iter());
        let msg = input_message(Input {
            peer_connect_status: vec![ConnectionStatus::default(); 2],
            disconnect_requested: false,
            start_frame: 0,
            ack_frame: NULL_FRAME,
            base_frame: NULL_FRAME,
            bytes: encoded,
        });

        protocol.handle_message(&msg);

        assert_eq!(protocol.last_recv_frame, NULL_FRAME);
        assert!(protocol.event_queue.is_empty());
    }
}
