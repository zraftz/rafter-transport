//! A newer connection epoch cannot be displaced by an older one arriving late.
//!
//! Sessions are monotonic per peer, so a delayed install naming a lower session
//! must be refused outright and the live epoch must stay current — otherwise a
//! reordered dial would quietly replace a good connection with a stale one.

use std::{
    net::{TcpListener, TcpStream},
    sync::Arc,
};

use super::*;

#[test]
fn an_older_delayed_epoch_cannot_replace_a_newer_live_epoch() {
    let epochs = Arc::new(InboundEpochs::default());
    let peer = PeerId::new("peer-a").expect("valid peer");
    let (newer_local, _newer_remote) = socket_pair();
    let (older_local, _older_remote) = socket_pair();

    let newer = epochs
        .install(
            peer.clone(),
            ConnectionSession::new(3).expect("session three"),
            Arc::new(newer_local),
        )
        .expect("epoch state")
        .expect("install newer epoch");
    let older = epochs
        .install(
            peer,
            ConnectionSession::new(2).expect("session two"),
            Arc::new(older_local),
        )
        .expect("epoch state");

    assert!(older.is_none());
    assert!(newer.is_current().expect("epoch state"));
}

#[test]
fn closing_the_current_connection_preserves_the_peer_session_floor() {
    let epochs = Arc::new(InboundEpochs::default());
    let peer = PeerId::new("peer-a").expect("valid peer");
    let install = |session| {
        let (local, remote) = socket_pair();
        let guard = epochs
            .install(
                peer.clone(),
                ConnectionSession::new(session).expect("valid session"),
                Arc::new(local),
            )
            .expect("epoch state");
        (guard, remote)
    };
    let (older, _older_remote) = install(2);
    let older = older.expect("install original epoch");
    let (current, _current_remote) = install(3);
    let current = current.expect("install replacement epoch");

    assert_eq!(older.while_current(|| true).expect("epoch state"), None);
    drop(older);
    assert!(current.is_current().expect("epoch state"));
    drop(current);

    let closed_session = ConnectionSession::new(3).expect("valid session");
    assert!(!epochs
        .is_current(&peer, closed_session)
        .expect("epoch state"));
    assert!(install(2).0.is_none());
    assert!(install(3).0.is_none());

    let (successor, _successor_remote) = install(4);
    let successor = successor.expect("install successor epoch");
    assert_eq!(
        successor.while_current(|| true).expect("epoch state"),
        Some(true)
    );
}

fn socket_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
    let address = listener.local_addr().expect("listener address");
    let client = TcpStream::connect(address).expect("connect loopback");
    let (server, _) = listener.accept().expect("accept loopback");
    (client, server)
}
