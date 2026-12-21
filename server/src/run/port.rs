//! Defines the channel boundary between a Run and its adapter.

use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::model::RunId;

use super::{InterruptedToolResult, RunCommand, RunEvent, RunHandle, RunPhaseControl};

pub struct RunPort {
    pub commands: mpsc::UnboundedReceiver<RunCommand>,
    pub events: mpsc::Sender<RunEvent>,
    pub(crate) phase: RunPhaseControl,
    /// Results the client supplied with a cancel action, read by a tool round
    /// that is settling because of that cancel.
    pub(crate) interrupt_resolutions: Arc<parking_lot::Mutex<Vec<InterruptedToolResult>>>,
}

impl RunPort {
    /// Takes the client-provided interrupted tool results attached to a cancel
    /// action. Cleared after taking so a later settle falls back to the generic
    /// interrupted text.
    pub(crate) fn take_interrupt_resolutions(&self) -> Vec<InterruptedToolResult> {
        std::mem::take(&mut *self.interrupt_resolutions.lock())
    }
}

pub struct RunSession {
    pub events: mpsc::Receiver<RunEvent>,
}

pub fn channel(run_id: RunId, capacity: usize) -> (RunPort, RunSession, RunHandle) {
    let (commands_tx, commands_rx) = mpsc::unbounded_channel();
    let (events_tx, events_rx) = mpsc::channel(capacity);
    let phase = RunPhaseControl::new();
    let cancellation = CancellationToken::new();
    let interrupt_resolutions = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let handle = RunHandle::new(
        run_id,
        phase.clone(),
        commands_tx,
        cancellation.clone(),
        interrupt_resolutions.clone(),
    );
    (
        RunPort {
            commands: commands_rx,
            events: events_tx,
            phase,
            interrupt_resolutions,
        },
        RunSession { events: events_rx },
        handle,
    )
}
