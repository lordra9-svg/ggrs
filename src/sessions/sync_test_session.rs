use std::collections::HashMap;

use crate::error::GgrsError;
use crate::frame_info::PlayerInput;
use crate::network::messages::ConnectionStatus;
use crate::sync_layer::SyncLayer;
use crate::{Config, Frame, GgrsRequest, PlayerHandle, NULL_FRAME};

/// A session for verifying that your game logic is deterministic, without any network involvement.
///
/// # How it works
///
/// Every call to [`advance_frame()`] performs the following sequence:
///
/// 1. **Save** — the current game state is saved.
/// 2. **Advance** — your game logic runs for one frame with the inputs you provided.
/// 3. **Roll back** — GGRS rewinds `check_distance` frames and re-simulates forward,
///    requesting a [`Load`] followed by `check_distance` × [`Advance`] requests.
/// 4. **Compare** — the checksums produced during re-simulation are compared against those
///    saved during the original run. A mismatch means your game is **not deterministic**:
///    the same inputs from the same state produced different results on separate runs.
///
/// If a checksum mismatch is detected, [`advance_frame()`] **panics** — this is intentional.
/// `SyncTestSession` is a development tool; a mismatch is a bug that must be fixed before shipping.
///
/// # All players are local
///
/// There is no network in a sync test. You must call [`add_local_input()`] for **every** player
/// handle (0 through `num_players - 1`) before each [`advance_frame()`] call, even in a
/// multi-player configuration.
///
/// # Limitations
///
/// - Sparse saving is incompatible with `SyncTestSession`: the session must save every frame
///   to have checksums available for the full check window.
/// - The `check_distance` must be less than `max_prediction_window`.
///
/// [`advance_frame()`]: Self::advance_frame
/// [`add_local_input()`]: Self::add_local_input
/// [`Load`]: crate::GgrsRequest::LoadGameState
/// [`Advance`]: crate::GgrsRequest::AdvanceFrame
pub struct SyncTestSession<T>
where
    T: Config,
{
    num_players: usize,
    max_prediction: usize,
    check_distance: usize,
    sync_layer: SyncLayer<T>,
    dummy_connect_status: Vec<ConnectionStatus>,
    checksum_history: HashMap<Frame, Option<u128>>,
    local_inputs: HashMap<PlayerHandle, PlayerInput<T::Input>>,
}

impl<T: Config> SyncTestSession<T> {
    pub(crate) fn new(
        num_players: usize,
        max_prediction: usize,
        check_distance: usize,
        input_delay: usize,
    ) -> Self {
        let mut dummy_connect_status = Vec::new();
        for _ in 0..num_players {
            dummy_connect_status.push(ConnectionStatus::default());
        }

        let mut sync_layer = SyncLayer::new(num_players, max_prediction);
        for i in 0..num_players {
            sync_layer.set_frame_delay(i, input_delay);
        }

        Self {
            num_players,
            max_prediction,
            check_distance,
            sync_layer,
            dummy_connect_status,
            checksum_history: HashMap::new(),
            local_inputs: HashMap::new(),
        }
    }

    /// Registers local input for a player for the current frame. This should be successfully called for every local player before calling [`advance_frame()`].
    /// If this is called multiple times for the same player before advancing the frame, older given inputs will be overwritten.
    /// In a sync test, all players are considered to be local, so you need to add input for all of them.
    ///
    /// # Errors
    /// - Returns [`InvalidRequest`] when the given handle is not valid (i.e. not between 0 and num_players).
    ///
    /// [`advance_frame()`]: Self#method.advance_frame
    /// [`InvalidRequest`]: GgrsError::InvalidRequest
    pub fn add_local_input(
        &mut self,
        player_handle: PlayerHandle,
        input: T::Input,
    ) -> Result<(), GgrsError> {
        if player_handle >= self.num_players {
            return Err(GgrsError::InvalidRequest {
                info: "The player handle you provided is not valid.".to_owned(),
            });
        }
        let player_input = PlayerInput::<T::Input>::new(self.sync_layer.current_frame(), input);
        self.local_inputs.insert(player_handle, player_input);
        Ok(())
    }

    /// In a sync test, this will advance the state by a single frame and afterwards rollback `check_distance` amount of frames,
    /// resimulate and compare checksums with the original states. Returns an order-sensitive [`Vec<GgrsRequest>`].
    /// You should fulfill all requests in the exact order they are provided. Failure to do so will cause panics later.
    ///
    /// # Errors
    /// - Returns [`InvalidRequest`] if local input is missing, does not fit in the input queue,
    ///   or the session has reached the maximum frame number.
    /// - Returns [`MismatchedChecksum`] if checksums don't match after resimulation.
    ///
    /// [`Vec<GgrsRequest>`]: GgrsRequest
    /// [`InvalidRequest`]: GgrsError::InvalidRequest
    /// [`MismatchedChecksum`]: GgrsError::MismatchedChecksum
    pub fn advance_frame(&mut self) -> Result<Vec<GgrsRequest<T>>, GgrsError> {
        if self.sync_layer.current_frame() == Frame::MAX {
            return Err(GgrsError::InvalidRequest {
                info: "Session reached the maximum frame number.".to_owned(),
            });
        }
        // We require inputs for all players before changing any session state:
        // comparing checksums prunes history and simulates rollbacks, so a
        // missing-input error must not be returned after that work ran.
        if self.num_players != self.local_inputs.len() {
            return Err(GgrsError::InvalidRequest {
                info: "Missing local input while calling advance_frame().".to_owned(),
            });
        }
        for (&handle, &input) in self.local_inputs.iter() {
            if !self.sync_layer.can_store_local_input(handle, input) {
                return Err(GgrsError::InvalidRequest {
                    info: format!(
                        "Local input for player {handle} does not fit in the input queue."
                    ),
                });
            }
        }

        let mut requests = Vec::new();

        // if we advanced far enough into the game do comparisons and rollbacks
        let current_frame = self.sync_layer.current_frame();
        if self.check_distance > 0 && current_frame > self.check_distance as i32 {
            // compare checksums of older frames to our checksum history (where only the first version of any checksum is recorded)
            let oldest_frame_to_check = current_frame - self.check_distance as Frame;
            let mismatched_frames: Vec<_> = (oldest_frame_to_check..=current_frame)
                .filter(|frame_to_check| !self.checksums_consistent(*frame_to_check))
                .collect();

            if !mismatched_frames.is_empty() {
                return Err(GgrsError::MismatchedChecksum {
                    current_frame,
                    mismatched_frames,
                });
            }

            // simulate rollbacks according to the check_distance
            let frame_to = self.sync_layer.current_frame() - self.check_distance as i32;
            self.adjust_gamestate(frame_to, &mut requests);
        }

        // pass all inputs into the sync layer
        for (&handle, &input) in self.local_inputs.iter() {
            // send the input into the sync layer
            if self.sync_layer.add_local_input(handle, input) == NULL_FRAME {
                return Err(GgrsError::InvalidRequest {
                    info: format!(
                        "Local input for player {handle} does not fit in the input queue."
                    ),
                });
            }
        }
        // clear local inputs after using them
        self.local_inputs.clear();

        // save the current frame in the synchronization layer
        // we can skip all the saving if the check_distance is 0
        if self.check_distance > 0 {
            requests.push(self.sync_layer.save_current_state());
        }

        // get the correct inputs for all players from the sync layer
        let inputs = self
            .sync_layer
            .synchronized_inputs(&self.dummy_connect_status);

        // advance the frame
        requests.push(GgrsRequest::AdvanceFrame { inputs });
        self.sync_layer.advance_frame();

        // since this is a sync test, we "cheat" by setting the last confirmed state to the (current state - check_distance), so the sync layer won't complain about missing
        // inputs from other players
        let safe_frame = self.sync_layer.current_frame() - self.check_distance as i32;

        self.sync_layer.set_last_confirmed_frame(safe_frame, false);

        // also, we update the dummy connect status to pretend that we received inputs from all players
        for con_stat in &mut self.dummy_connect_status {
            con_stat.last_frame = self.sync_layer.current_frame();
        }

        Ok(requests)
    }

    /// Returns the current frame of a session.
    pub fn current_frame(&self) -> Frame {
        self.sync_layer.current_frame()
    }

    /// Returns the number of players this session was constructed with.
    pub fn num_players(&self) -> usize {
        self.num_players
    }

    /// Returns the maximum prediction window of a session.
    pub fn max_prediction(&self) -> usize {
        self.max_prediction
    }

    /// Returns the check distance set on creation, i.e. the length of the simulated rollbacks
    pub fn check_distance(&self) -> usize {
        self.check_distance
    }

    /// Updates the `checksum_history` and checks if the checksum is identical if it already has been recorded once
    fn checksums_consistent(&mut self, frame_to_check: Frame) -> bool {
        // remove entries older than the `check_distance`
        let oldest_allowed_frame = self.sync_layer.current_frame() - self.check_distance as i32;
        self.checksum_history
            .retain(|&k, _| k >= oldest_allowed_frame);

        let Some(latest_cell) = self.sync_layer.saved_state_by_frame(frame_to_check) else {
            return true;
        };
        if let Some(&cs) = self.checksum_history.get(&latest_cell.frame()) {
            cs == latest_cell.checksum()
        } else {
            self.checksum_history
                .insert(latest_cell.frame(), latest_cell.checksum());
            true
        }
    }

    fn adjust_gamestate(&mut self, frame_to: Frame, requests: &mut Vec<GgrsRequest<T>>) {
        let start_frame = self.sync_layer.current_frame();
        let count = start_frame - frame_to;

        // rollback to the first incorrect state
        requests.push(self.sync_layer.load_frame(frame_to));
        self.sync_layer.reset_prediction();
        assert_eq!(self.sync_layer.current_frame(), frame_to);

        // step forward to the previous current state
        for i in 0..count {
            let inputs = self
                .sync_layer
                .synchronized_inputs(&self.dummy_connect_status);

            // first save (except in the first step, because we just loaded that state)
            if i > 0 {
                requests.push(self.sync_layer.save_current_state());
            }
            // then advance
            self.sync_layer.advance_frame();

            requests.push(GgrsRequest::AdvanceFrame { inputs });
        }
        assert_eq!(self.sync_layer.current_frame(), start_frame);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PredictRepeatLast;
    use std::net::SocketAddr;

    struct TestConfig;

    impl Config for TestConfig {
        type Input = u8;
        type InputPredictor = PredictRepeatLast;
        type State = ();
        type Address = SocketAddr;
    }

    fn fulfill(requests: Vec<GgrsRequest<TestConfig>>) {
        for request in requests {
            if let GgrsRequest::SaveGameState { cell, frame } = request {
                cell.save(frame, Some(()), Some(frame as u128));
            }
        }
    }

    #[test]
    fn rejected_local_input_does_not_advance_the_session() {
        // Fill the queue so the next input cannot be stored.
        let mut session = SyncTestSession::<TestConfig>::new(1, 8, 2, 127);
        session.add_local_input(0, 0).unwrap();
        let requests = session.advance_frame().unwrap();
        fulfill(requests);
        assert_eq!(session.current_frame(), 1);

        session.add_local_input(0, 1).unwrap();
        // The queue preflight rejects before any checksum or rollback work.
        let result = session.advance_frame();
        let Err(error) = result else {
            panic!("an unstored local input must not silently advance");
        };
        assert!(matches!(error, GgrsError::InvalidRequest { .. }));
        assert_eq!(session.current_frame(), 1);
        assert_eq!(session.local_inputs.len(), 1);

        // A configuration that fits the queue continues storing every input.
        let delay = 124;
        let check_distance = 2;
        let mut session = SyncTestSession::<TestConfig>::new(1, 128, check_distance, delay);
        for frame in 0..40 {
            session.add_local_input(0, frame as u8).unwrap();
            fulfill(session.advance_frame().unwrap());
            assert_eq!(
                session.sync_layer.last_added_frame(0),
                frame + delay as i32,
                "frame {frame} must be stored, not dropped"
            );
        }
    }

    #[test]
    fn advance_at_frame_limit_errors_before_preflight() {
        let mut session = SyncTestSession::<TestConfig>::new(1, 8, 0, 0);
        session
            .sync_layer
            .set_current_frame_for_test(Frame::MAX - 1);
        session.add_local_input(0, 1).unwrap();
        let error = match session.advance_frame() {
            Ok(_) => panic!("no input was stored for the resumed frame"),
            Err(error) => error,
        };
        match error {
            GgrsError::InvalidRequest { info } => {
                // The terminal-frame guard must not reject Frame::MAX - 1.
                assert!(info.contains("queue"), "unexpected error: {info}");
            }
            other => panic!("unexpected error: {other:?}"),
        }

        session.sync_layer.set_current_frame_for_test(Frame::MAX);
        session.add_local_input(0, 2).unwrap();
        let error = match session.advance_frame() {
            Ok(_) => panic!("advancing past the frame limit must fail"),
            Err(error) => error,
        };
        match error {
            GgrsError::InvalidRequest { info } => {
                assert!(info.contains("maximum frame"), "unexpected error: {info}");
            }
            other => panic!("unexpected error: {other:?}"),
        }
        assert_eq!(session.current_frame(), Frame::MAX);
        assert_eq!(session.local_inputs.len(), 1);
    }

    #[test]
    fn missing_input_returns_before_checksum_mismatch() {
        let mut session = SyncTestSession::<TestConfig>::new(1, 8, 2, 0);
        for frame in 0..10 {
            session.add_local_input(0, frame as u8).unwrap();
            fulfill(session.advance_frame().unwrap());
        }
        assert_eq!(session.current_frame(), 10);

        // Corrupt a checksum in the current check window so the next checksum
        // comparison would fail if it ran.
        let frame = (session.current_frame() - session.check_distance as Frame).max(0);
        let previous = session.checksum_history.insert(frame, Some(999_999));
        assert!(previous.is_some(), "frame {frame} should be in history");

        // Missing input must be reported before comparing checksums or
        // simulating rollback requests.
        let result = session.advance_frame();
        assert!(matches!(result, Err(GgrsError::InvalidRequest { .. })));
        assert_eq!(
            session.checksum_history.get(&frame),
            Some(&Some(999_999)),
            "the rejected call must not touch checksum history"
        );

        // Adding the missing input exposes the corrupted checksum as before.
        session.add_local_input(0, 10).unwrap();
        let result = session.advance_frame();
        assert!(matches!(result, Err(GgrsError::MismatchedChecksum { .. })));
    }
}
