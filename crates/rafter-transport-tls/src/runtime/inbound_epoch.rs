//! In-memory fencing for superseded inbound connection epochs.

use std::{
    collections::BTreeMap,
    net::{Shutdown, TcpStream},
    sync::{Arc, Mutex},
};

use crate::{ConnectionSession, PeerId};

#[derive(Debug)]
struct PeerEpoch {
    // Retained after the socket closes to fence delayed installs.
    latest_session: ConnectionSession,
    socket: Option<Arc<TcpStream>>,
}

#[derive(Debug, Default)]
pub(crate) struct InboundEpochs {
    peers: Mutex<BTreeMap<PeerId, PeerEpoch>>,
}

impl InboundEpochs {
    pub(crate) fn install(
        self: &Arc<Self>,
        peer: PeerId,
        session: ConnectionSession,
        socket: Arc<TcpStream>,
    ) -> Result<Option<InboundEpochGuard>, ()> {
        let previous = {
            let mut peers = self.peers.lock().map_err(|_| ())?;
            if peers
                .get(&peer)
                .is_some_and(|epoch| epoch.latest_session >= session)
            {
                return Ok(None);
            }
            peers
                .insert(
                    peer.clone(),
                    PeerEpoch {
                        latest_session: session,
                        socket: Some(socket),
                    },
                )
                .and_then(|epoch| epoch.socket)
        };
        if let Some(previous) = previous {
            let _ = previous.shutdown(Shutdown::Both);
        }
        Ok(Some(InboundEpochGuard {
            epochs: Arc::clone(self),
            peer,
            session,
        }))
    }

    pub(crate) fn is_current(&self, peer: &PeerId, session: ConnectionSession) -> Result<bool, ()> {
        self.peers
            .lock()
            .map(|peers| is_current_epoch(&peers, peer, session))
            .map_err(|_| ())
    }

    fn while_current<R>(
        &self,
        peer: &PeerId,
        session: ConnectionSession,
        operation: impl FnOnce() -> R,
    ) -> Result<Option<R>, ()> {
        let peers = self.peers.lock().map_err(|_| ())?;
        if !is_current_epoch(&peers, peer, session) {
            return Ok(None);
        }
        Ok(Some(operation()))
    }

    fn clear_if_current(&self, peer: &PeerId, session: ConnectionSession) {
        let Ok(mut peers) = self.peers.lock() else {
            return;
        };
        if let Some(epoch) = peers
            .get_mut(peer)
            .filter(|epoch| epoch.latest_session == session)
        {
            epoch.socket = None;
        }
    }

    pub(crate) fn shutdown_all(&self) -> Result<(), ()> {
        let peers = self.peers.lock().map_err(|_| ())?;
        for socket in peers.values().filter_map(|epoch| epoch.socket.as_ref()) {
            let _ = socket.shutdown(Shutdown::Both);
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct InboundEpochGuard {
    epochs: Arc<InboundEpochs>,
    peer: PeerId,
    session: ConnectionSession,
}

impl InboundEpochGuard {
    pub(crate) fn is_current(&self) -> Result<bool, ()> {
        self.epochs.is_current(&self.peer, self.session)
    }

    /// Runs one nonblocking admission action only while this epoch remains
    /// current. Installation of a newer epoch uses the same lock, so the action
    /// linearizes wholly before or wholly after supersession.
    pub(crate) fn while_current<R>(&self, operation: impl FnOnce() -> R) -> Result<Option<R>, ()> {
        self.epochs
            .while_current(&self.peer, self.session, operation)
    }
}

fn is_current_epoch(
    peers: &BTreeMap<PeerId, PeerEpoch>,
    peer: &PeerId,
    session: ConnectionSession,
) -> bool {
    peers
        .get(peer)
        .is_some_and(|epoch| epoch.latest_session == session && epoch.socket.is_some())
}

impl Drop for InboundEpochGuard {
    fn drop(&mut self) {
        self.epochs.clear_if_current(&self.peer, self.session);
    }
}

#[cfg(test)]
#[path = "inbound_epoch_test.rs"]
mod tests;
