//! Shutdown drains what admission already accepted.
//!
//! Work taken before the sender stopped accepting must still reach the peer,
//! and the transport must report itself stopping while it finishes — anything
//! less silently loses frames a caller was told had been queued.

mod support;

use std::{
    io::Read as _,
    net::TcpListener,
    time::{Duration, Instant},
};

use rafter_service::RaftTransport;
use rafter_transport_tls::{
    RuntimeLimits, TransportHealth, TransportIoTimeouts, TransportRuntimeTimeouts,
    TransportTimeouts,
};

use support::runtime::{wait_until, RuntimeFixture};

#[test]
fn graceful_shutdown_drains_work_accepted_before_admission_closes() {
    let fixture = RuntimeFixture::new(RuntimeLimits::default());
    let receiver = fixture.start_b();
    let sender = fixture.start_a(fixture.endpoints_to_b(receiver.local_addr()));

    sender
        .sender()
        .send(RuntimeFixture::vote())
        .expect("warm connection");
    assert!(wait_until(Duration::from_secs(3), || {
        receiver
            .inbound()
            .drain(1)
            .expect("drain warm-up frame")
            .len()
            == 1
    }));
    assert_eq!(sender.diagnostics().active_outbound_connections, 1);

    for _ in 0..4 {
        sender
            .sender()
            .send(RuntimeFixture::vote())
            .expect("accept work before shutdown");
    }
    sender.shutdown();
    assert_eq!(sender.health(), TransportHealth::Stopping);
    sender.join().expect("join drained sender runtime");

    let mut delivered = 0_usize;
    assert!(wait_until(Duration::from_secs(3), || {
        delivered += receiver
            .inbound()
            .drain(8)
            .expect("drain shutdown frames")
            .len();
        delivered == 4
    }));

    receiver.join().expect("join receiver runtime");
}

#[test]
fn graceful_shutdown_interrupts_an_in_flight_outbound_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind stalled peer");
    listener.set_nonblocking(true).expect("poll for connection");
    let grace = Duration::from_millis(50);
    let handshake_timeout = Duration::from_secs(3);
    let timeouts = TransportTimeouts::new(
        TransportIoTimeouts::new(
            Duration::from_secs(1),
            handshake_timeout,
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .expect("valid I/O timeouts"),
        TransportRuntimeTimeouts::new(
            Duration::from_millis(100),
            Duration::from_millis(250),
            grace,
        )
        .expect("valid runtime timeouts"),
    );
    let fixture = RuntimeFixture::new(RuntimeLimits::default()).with_timeouts(timeouts);
    let sender = fixture.start_a(fixture.endpoints_to_b(listener.local_addr().expect("address")));
    sender
        .sender()
        .send(RuntimeFixture::vote())
        .expect("queue work that cannot drain without a handshake");

    let mut accepted = None;
    assert!(wait_until(Duration::from_secs(2), || {
        accepted = listener.accept().ok().map(|(socket, _)| socket);
        accepted.is_some()
    }));
    let mut stalled_peer = accepted.expect("outbound socket connected");
    stalled_peer.set_nonblocking(false).expect("blocking read");
    stalled_peer
        .set_read_timeout(Some(Duration::from_secs(1)))
        .expect("bound the ClientHello read");
    let mut record_type = [0];
    stalled_peer
        .read_exact(&mut record_type)
        .expect("observe ClientHello before starting shutdown");
    assert_eq!(record_type, [22], "expected a TLS handshake record");

    let start = Instant::now();
    sender.shutdown();
    sender.join().expect("sender leaves a stalled handshake");
    // Allow scheduler delay while distinguishing the grace period from the
    // much longer handshake timeout. Keep the unresponsive peer open.
    assert!(start.elapsed() < grace + Duration::from_millis(500));
    drop(stalled_peer);
}
