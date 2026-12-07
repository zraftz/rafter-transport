//! Outbound TCP whose connect and I/O waits observe the graceful drain deadline.

use std::{
    io::{self, Read, Write},
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use mio::{net::TcpStream, Events, Interest, Poll, Token};

use crate::runtime::RuntimeControl;

const SOCKET_TOKEN: Token = Token(0);

/// The sender owns this socket throughout TCP connect, negotiation, and writes.
/// The poller keeps network readiness separate from the grace timer, so a
/// connection attempt never needs a detached blocking worker.
pub(super) struct OutboundSocket {
    stream: TcpStream,
    poll: Poll,
    events: Events,
    interest: Interest,
    control: Arc<RuntimeControl>,
    poll_interval: Duration,
    deadline: Instant,
}

impl OutboundSocket {
    pub(super) fn connect(
        address: SocketAddr,
        control: Arc<RuntimeControl>,
        connect_timeout: Duration,
        poll_interval: Duration,
    ) -> io::Result<Self> {
        let deadline = deadline_after(connect_timeout)?;
        let poll = Poll::new()?;
        let mut stream = TcpStream::connect(address)?;
        let interest = Interest::WRITABLE;
        poll.registry()
            .register(&mut stream, SOCKET_TOKEN, interest)?;
        let mut socket = Self {
            stream,
            poll,
            events: Events::with_capacity(1),
            interest,
            control,
            poll_interval,
            deadline,
        };
        loop {
            socket.wait_ready(Interest::WRITABLE)?;
            if let Some(error) = socket.stream.take_error()? {
                return Err(error);
            }
            // Readiness can be spurious. A peer address confirms that TCP
            // actually connected, even when the socket reports no error.
            if socket.stream.peer_addr().is_ok() {
                socket.stream.set_nodelay(true)?;
                return Ok(socket);
            }
        }
    }

    pub(super) fn begin_timeout(&mut self, timeout: Duration) -> io::Result<()> {
        self.deadline = deadline_after(timeout)?;
        Ok(())
    }

    fn wait_budget(&self) -> io::Result<Duration> {
        let remaining = self
            .deadline
            .saturating_duration_since(Instant::now())
            .min(self.control.shutdown_wait_limit());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "outbound I/O or shutdown grace deadline expired",
            ));
        }
        Ok(remaining.min(self.poll_interval))
    }

    fn wait_ready(&mut self, interest: Interest) -> io::Result<()> {
        if self.interest != interest {
            self.poll
                .registry()
                .reregister(&mut self.stream, SOCKET_TOKEN, interest)?;
            self.interest = interest;
        }
        loop {
            let wait = self.wait_budget()?;
            match self.poll.poll(&mut self.events, Some(wait)) {
                Ok(()) if !self.events.is_empty() => return Ok(()),
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }

    fn retry_io<T>(
        &mut self,
        interest: Interest,
        mut attempt: impl FnMut(&mut TcpStream) -> io::Result<T>,
    ) -> io::Result<T> {
        loop {
            let _ = self.wait_budget()?;
            match attempt(&mut self.stream) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.wait_ready(interest)?;
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                result => return result,
            }
        }
    }
}

impl Read for OutboundSocket {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        self.retry_io(Interest::READABLE, |stream| stream.read(output))
    }
}

impl Write for OutboundSocket {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        self.retry_io(Interest::WRITABLE, |stream| stream.write(input))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.retry_io(Interest::WRITABLE, Write::flush)
    }
}

fn deadline_after(timeout: Duration) -> io::Result<Instant> {
    Instant::now().checked_add(timeout).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "outbound I/O timeout exceeds the platform clock range",
        )
    })
}
