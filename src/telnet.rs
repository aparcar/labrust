//! Minimal telnet client with the RFC 2217 COM-PORT-OPTION, enough to talk
//! to the `telnet(rfc2217)` ser2net accepter labgrid exporters start.
//!
//! Option negotiation follows RFC 854's rule to acknowledge only requests
//! that change an option's state, so it cannot loop.

pub const IAC: u8 = 255;
const DONT: u8 = 254;
const DO: u8 = 253;
const WONT: u8 = 252;
const WILL: u8 = 251;
const SB: u8 = 250;
const SE: u8 = 240;

const BINARY: u8 = 0;
const ECHO: u8 = 1;
const SGA: u8 = 3;
const COM_PORT_OPTION: u8 = 44;
const SET_BAUDRATE: u8 = 1;

/// Options we are willing to enable on our side.
fn local_supported(opt: u8) -> bool {
    matches!(opt, BINARY | SGA | COM_PORT_OPTION)
}

/// Options we accept the server enabling on its side.
fn remote_supported(opt: u8) -> bool {
    matches!(opt, BINARY | SGA | ECHO)
}

#[derive(Clone, Copy)]
enum St {
    Data,
    Iac,
    Verb(u8),
    Sb,
    SbIac,
}

pub struct Telnet {
    st: St,
    /// option enabled on our side (we WILL)
    local: [bool; 256],
    /// we sent WILL and wait for the answer
    local_req: [bool; 256],
    /// option enabled on the server side (it WILLs)
    remote: [bool; 256],
    /// we sent DO and wait for the answer
    remote_req: [bool; 256],
    /// previous data byte was a CR in non-binary mode
    after_cr: bool,
    baudrate: u32,
}

impl Telnet {
    /// Returns the codec and the bytes to send to start negotiation.
    pub fn new(baudrate: u32) -> (Telnet, Vec<u8>) {
        let mut t = Telnet {
            st: St::Data,
            local: [false; 256],
            local_req: [false; 256],
            remote: [false; 256],
            remote_req: [false; 256],
            after_cr: false,
            baudrate,
        };
        let mut out = Vec::new();
        for opt in [BINARY, SGA, COM_PORT_OPTION] {
            t.local_req[opt as usize] = true;
            out.extend_from_slice(&[IAC, WILL, opt]);
        }
        for opt in [BINARY, SGA] {
            t.remote_req[opt as usize] = true;
            out.extend_from_slice(&[IAC, DO, opt]);
        }
        (t, out)
    }

    /// Process bytes from the server: payload goes to `data`, negotiation
    /// answers go to `reply`.
    pub fn receive(&mut self, input: &[u8], data: &mut Vec<u8>, reply: &mut Vec<u8>) {
        for &b in input {
            self.st = match self.st {
                St::Data => {
                    if b == IAC {
                        St::Iac
                    } else {
                        self.data_byte(b, data);
                        St::Data
                    }
                }
                St::Iac => match b {
                    IAC => {
                        self.data_byte(IAC, data);
                        St::Data
                    }
                    WILL | WONT | DO | DONT => St::Verb(b),
                    SB => St::Sb,
                    // NOP, GA, BRK, ... carry no data
                    _ => St::Data,
                },
                St::Verb(verb) => {
                    self.negotiate(verb, b, reply);
                    St::Data
                }
                // subnegotiation contents (e.g. COM-PORT notifications) are
                // not needed and are discarded
                St::Sb => {
                    if b == IAC {
                        St::SbIac
                    } else {
                        St::Sb
                    }
                }
                St::SbIac => match b {
                    SE => St::Data,
                    _ => St::Sb, // IAC IAC (escaped 255) or garbage
                },
            };
        }
    }

    fn data_byte(&mut self, b: u8, data: &mut Vec<u8>) {
        if self.after_cr {
            self.after_cr = false;
            // CR NUL is a bare CR in non-binary mode
            if b == 0 {
                return;
            }
        }
        if b == b'\r' && !self.remote[BINARY as usize] {
            self.after_cr = true;
        }
        data.push(b);
    }

    fn negotiate(&mut self, verb: u8, opt: u8, reply: &mut Vec<u8>) {
        let o = opt as usize;
        match verb {
            DO => {
                if local_supported(opt) {
                    if !self.local[o] {
                        self.local[o] = true;
                        if !self.local_req[o] {
                            reply.extend_from_slice(&[IAC, WILL, opt]);
                        }
                        if opt == COM_PORT_OPTION {
                            self.set_baudrate(reply);
                        }
                    }
                    self.local_req[o] = false;
                } else {
                    reply.extend_from_slice(&[IAC, WONT, opt]);
                }
            }
            DONT => {
                if self.local[o] {
                    self.local[o] = false;
                    reply.extend_from_slice(&[IAC, WONT, opt]);
                }
                // a DONT answering our WILL needs no reply
                self.local_req[o] = false;
            }
            WILL => {
                if remote_supported(opt) {
                    if !self.remote[o] {
                        self.remote[o] = true;
                        if !self.remote_req[o] {
                            reply.extend_from_slice(&[IAC, DO, opt]);
                        }
                    }
                    self.remote_req[o] = false;
                } else {
                    reply.extend_from_slice(&[IAC, DONT, opt]);
                }
            }
            WONT => {
                if self.remote[o] {
                    self.remote[o] = false;
                    reply.extend_from_slice(&[IAC, DONT, opt]);
                }
                self.remote_req[o] = false;
            }
            _ => unreachable!(),
        }
    }

    fn set_baudrate(&self, reply: &mut Vec<u8>) {
        reply.extend_from_slice(&[IAC, SB, COM_PORT_OPTION, SET_BAUDRATE]);
        for b in self.baudrate.to_be_bytes() {
            reply.push(b);
            if b == IAC {
                reply.push(IAC);
            }
        }
        reply.extend_from_slice(&[IAC, SE]);
    }

    /// Encode user input for sending.
    pub fn encode(&self, input: &[u8], out: &mut Vec<u8>) {
        for &b in input {
            match b {
                IAC => out.extend_from_slice(&[IAC, IAC]),
                b'\r' if !self.local[BINARY as usize] => out.extend_from_slice(&[b'\r', 0]),
                _ => out.push(b),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rx(t: &mut Telnet, input: &[u8]) -> (Vec<u8>, Vec<u8>) {
        let (mut d, mut r) = (Vec::new(), Vec::new());
        t.receive(input, &mut d, &mut r);
        (d, r)
    }

    #[test]
    fn initial_negotiation_and_baudrate() {
        let (mut t, init) = Telnet::new(115200);
        assert_eq!(
            init,
            [IAC, WILL, 0, IAC, WILL, 3, IAC, WILL, 44, IAC, DO, 0, IAC, DO, 3]
        );
        // ser2net acknowledges; acks must not be answered again, except that
        // enabling COM-PORT-OPTION triggers SET-BAUDRATE
        let (d, r) = rx(
            &mut t,
            &[IAC, DO, 0, IAC, DO, 3, IAC, DO, 44, IAC, WILL, 0, IAC, WILL, 3],
        );
        assert!(d.is_empty());
        assert_eq!(r, [IAC, SB, 44, 1, 0x00, 0x01, 0xC2, 0x00, IAC, SE]);
        // repeated requests for enabled options are ignored
        let (_, r) = rx(&mut t, &[IAC, DO, 0, IAC, WILL, 0]);
        assert!(r.is_empty());
        // server offers echo: accepted; unknown options refused
        let (_, r) = rx(&mut t, &[IAC, WILL, 1, IAC, DO, 24, IAC, WILL, 31]);
        assert_eq!(r, [IAC, DO, 1, IAC, WONT, 24, IAC, DONT, 31]);
    }

    #[test]
    fn data_and_escapes() {
        let (mut t, _) = Telnet::new(9600);
        // split across calls, including inside IAC sequences
        let (d1, _) = rx(&mut t, b"ab\xff");
        let (d2, _) = rx(&mut t, b"\xffc\xff\xfa\x2c\x65");
        let (d3, _) = rx(&mut t, b"\x00\x00\xff\xff\x01\xff\xf0d");
        assert_eq!(d1, b"ab");
        assert_eq!(d2, b"\xffc");
        assert_eq!(d3, b"d");
        // non-binary: CR NUL -> CR
        let (d, _) = rx(&mut t, b"x\r\0y\r\nz");
        assert_eq!(d, b"x\ry\r\nz");
    }

    #[test]
    fn binary_mode() {
        let (mut t, _) = Telnet::new(115200);
        rx(&mut t, &[IAC, DO, 0, IAC, WILL, 0]);
        let (d, _) = rx(&mut t, b"\r\0");
        assert_eq!(d, b"\r\0");
        let mut out = Vec::new();
        t.encode(b"\r\xff", &mut out);
        assert_eq!(out, b"\r\xff\xff");
    }

    #[test]
    fn refused_options() {
        let (mut t, _) = Telnet::new(115200);
        // server refuses binary both ways: answers to our requests, no reply
        let (_, r) = rx(&mut t, &[IAC, DONT, 0, IAC, WONT, 0]);
        assert!(r.is_empty());
        let mut out = Vec::new();
        t.encode(b"\r", &mut out);
        assert_eq!(out, b"\r\0");
    }
}
