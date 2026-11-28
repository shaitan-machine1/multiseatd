//! Bounded native control frames. No device/VT policy, payload interpretation,
//! executor or implicit reconnect. A connection belongs to one authenticated peer.
pub mod lifecycle;
#[cfg(feature = "server")]
pub mod server;
pub mod transport;

use std::io;
use std::os::fd::OwnedFd;
use uuid::Uuid;

pub const MAGIC: [u8; 4] = *b"SGSC";
pub const VERSION: u16 = 1;
pub const HEADER_LEN: usize = 32;
pub const MAX_FRAME: usize = 65_536;
pub const MAX_PAYLOAD: usize = 4096;
pub const MAX_PENDING: usize = 128;
pub const MAX_CONTEXTS: usize = 4096;
pub const MAX_RESOURCES: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u16)]
pub enum Opcode {
    OpenContext = 1,
    OpenConnection = 2,
    OpenAccess = 3,
    CloseAccess = 4,
    EnableContext = 5,
    DisableContext = 6,
    CloseContext = 7,
}
impl TryFrom<u16> for Opcode {
    type Error = io::Error;
    fn try_from(value: u16) -> io::Result<Self> {
        match value {
            1 => Ok(Self::OpenContext),
            2 => Ok(Self::OpenConnection),
            3 => Ok(Self::OpenAccess),
            4 => Ok(Self::CloseAccess),
            5 => Ok(Self::EnableContext),
            6 => Ok(Self::DisableContext),
            7 => Ok(Self::CloseContext),
            _ => Err(invalid("unknown control opcode")),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u32)]
pub enum Status {
    Success = 0,
    InvalidArgument = 1,
    NotAuthorized = 2,
    NotFound = 3,
    NotReady = 4,
    Busy = 5,
    LimitExceeded = 6,
    Stopping = 7,
    WithdrawalFailed = 8,
    CriticalFailure = 9,
    Unsupported = 10,
}
impl TryFrom<u32> for Status {
    type Error = io::Error;
    fn try_from(value: u32) -> io::Result<Self> {
        match value {
            0 => Ok(Self::Success),
            1 => Ok(Self::InvalidArgument),
            2 => Ok(Self::NotAuthorized),
            3 => Ok(Self::NotFound),
            4 => Ok(Self::NotReady),
            5 => Ok(Self::Busy),
            6 => Ok(Self::LimitExceeded),
            7 => Ok(Self::Stopping),
            8 => Ok(Self::WithdrawalFailed),
            9 => Ok(Self::CriticalFailure),
            10 => Ok(Self::Unsupported),
            _ => Err(invalid("unknown result status")),
        }
    }
}

#[derive(Debug)]
pub struct Frame {
    pub request_id: u64,
    pub opcode: Opcode,
    pub reply: bool,
    pub status: Status,
    pub payload: Vec<u8>,
    pub descriptor: Option<OwnedFd>,
}
#[derive(Clone, Copy, Debug)]
pub struct Header {
    pub request_id: u64,
    pub opcode: Opcode,
    pub reply: bool,
    pub status: Status,
    pub payload_len: usize,
    pub descriptors: usize,
}
impl Header {
    pub fn decode(bytes: &[u8; HEADER_LEN]) -> io::Result<Self> {
        if bytes[..4] != MAGIC || u16::from_be_bytes(bytes[4..6].try_into().unwrap()) != VERSION {
            return Err(invalid("incompatible control version"));
        }
        if bytes[22..24] != [0, 0] || bytes[28..32] != [0; 4] {
            return Err(invalid("nonzero reserved fields"));
        }
        let code = u16::from_be_bytes(bytes[6..8].try_into().unwrap());
        let header = Self {
            opcode: Opcode::try_from(code & 0x7fff)?,
            reply: code & 0x8000 != 0,
            request_id: u64::from_be_bytes(bytes[8..16].try_into().unwrap()),
            payload_len: u32::from_be_bytes(bytes[16..20].try_into().unwrap()) as usize,
            descriptors: u16::from_be_bytes(bytes[20..22].try_into().unwrap()) as usize,
            status: Status::try_from(u32::from_be_bytes(bytes[24..28].try_into().unwrap()))?,
        };
        header.validate()?;
        Ok(header)
    }
    fn validate(self) -> io::Result<()> {
        if self.request_id == 0 || self.payload_len > MAX_FRAME - HEADER_LEN || self.descriptors > 1
        {
            return Err(invalid("control frame bound exceeded"));
        }
        if !self.reply && self.status != Status::Success {
            return Err(invalid("request has a result status"));
        }
        let expected = usize::from(
            self.reply && self.opcode == Opcode::OpenConnection && self.status == Status::Success,
        );
        if self.descriptors != expected {
            return Err(invalid("descriptor count does not match operation"));
        }
        if self.status != Status::Success && self.payload_len > MAX_PAYLOAD {
            return Err(invalid("error text exceeds limit"));
        }
        Ok(())
    }
    pub fn encode(self) -> io::Result<[u8; HEADER_LEN]> {
        self.validate()?;
        let mut bytes = [0; HEADER_LEN];
        bytes[..4].copy_from_slice(&MAGIC);
        bytes[4..6].copy_from_slice(&VERSION.to_be_bytes());
        bytes[6..8].copy_from_slice(
            &((self.opcode as u16) | if self.reply { 0x8000 } else { 0 }).to_be_bytes(),
        );
        bytes[8..16].copy_from_slice(&self.request_id.to_be_bytes());
        bytes[16..20].copy_from_slice(&(self.payload_len as u32).to_be_bytes());
        bytes[20..22].copy_from_slice(&(self.descriptors as u16).to_be_bytes());
        bytes[24..28].copy_from_slice(&(self.status as u32).to_be_bytes());
        Ok(bytes)
    }
}
impl Frame {
    pub fn request(request_id: u64, operation: &Operation) -> io::Result<Self> {
        Ok(Self {
            request_id,
            opcode: operation.opcode(),
            reply: false,
            status: Status::Success,
            payload: operation.encode()?,
            descriptor: None,
        })
    }
    pub fn header(&self) -> io::Result<[u8; HEADER_LEN]> {
        Header {
            request_id: self.request_id,
            opcode: self.opcode,
            reply: self.reply,
            status: self.status,
            payload_len: self.payload.len(),
            descriptors: usize::from(self.descriptor.is_some()),
        }
        .encode()
    }
    pub fn operation(&self) -> io::Result<Operation> {
        if self.reply {
            return Err(invalid("reply is not an operation"));
        }
        Operation::decode(self.opcode, &self.payload)
    }
    pub fn response(
        &self,
        status: Status,
        payload: Vec<u8>,
        descriptor: Option<OwnedFd>,
    ) -> io::Result<Self> {
        if self.reply {
            return Err(invalid("cannot respond to a reply"));
        }
        let frame = Self {
            request_id: self.request_id,
            opcode: self.opcode,
            reply: true,
            status,
            payload,
            descriptor,
        };
        frame.header()?;
        Ok(frame)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Requester {
    pub pid: u32,
    pub start_time: u64,
}
impl Requester {
    fn validate(self) -> io::Result<()> {
        if self.pid == 0 || self.pid > i32::MAX as u32 || self.start_time == 0 {
            Err(invalid("invalid requester identity"))
        } else {
            Ok(())
        }
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Operation {
    OpenContext {
        context: Uuid,
        seat: String,
        enabled: bool,
    },
    OpenConnection {
        context: Uuid,
        requester: Requester,
        payload: Vec<u8>,
    },
    OpenAccess {
        context: Uuid,
        requester: Requester,
        payload: Vec<u8>,
    },
    CloseAccess {
        context: Uuid,
        access: Uuid,
    },
    EnableContext(Uuid),
    DisableContext(Uuid),
    CloseContext(Uuid),
}
impl Operation {
    pub fn opcode(&self) -> Opcode {
        match self {
            Self::OpenContext { .. } => Opcode::OpenContext,
            Self::OpenConnection { .. } => Opcode::OpenConnection,
            Self::OpenAccess { .. } => Opcode::OpenAccess,
            Self::CloseAccess { .. } => Opcode::CloseAccess,
            Self::EnableContext(_) => Opcode::EnableContext,
            Self::DisableContext(_) => Opcode::DisableContext,
            Self::CloseContext(_) => Opcode::CloseContext,
        }
    }
    pub fn context(&self) -> Uuid {
        match self {
            Self::OpenContext { context, .. }
            | Self::OpenConnection { context, .. }
            | Self::OpenAccess { context, .. }
            | Self::CloseAccess { context, .. } => *context,
            Self::EnableContext(id) | Self::DisableContext(id) | Self::CloseContext(id) => *id,
        }
    }
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        validate_id(self.context())?;
        let mut out = self.context().as_bytes().to_vec();
        match self {
            Self::OpenContext { seat, enabled, .. } => {
                validate_seat(seat)?;
                out.extend_from_slice(&(seat.len() as u16).to_be_bytes());
                out.extend_from_slice(seat.as_bytes());
                out.push(u8::from(*enabled));
            }
            Self::OpenConnection {
                requester, payload, ..
            }
            | Self::OpenAccess {
                requester, payload, ..
            } => {
                requester.validate()?;
                if payload.len() > MAX_PAYLOAD {
                    return Err(invalid("service payload exceeds limit"));
                }
                out.extend_from_slice(&requester.pid.to_be_bytes());
                out.extend_from_slice(&requester.start_time.to_be_bytes());
                out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                out.extend_from_slice(payload);
            }
            Self::CloseAccess { access, .. } => {
                validate_id(*access)?;
                out.extend_from_slice(access.as_bytes());
            }
            _ => {}
        }
        Ok(out)
    }
    pub fn decode(opcode: Opcode, payload: &[u8]) -> io::Result<Self> {
        let mut input = Decoder(payload);
        let context = input.id()?;
        let operation = match opcode {
            Opcode::OpenContext => {
                let len = u16::from_be_bytes(input.take(2)?.try_into().unwrap()) as usize;
                let seat = std::str::from_utf8(input.take(len)?)
                    .map_err(|_| invalid("invalid seat UTF-8"))?
                    .to_owned();
                validate_seat(&seat)?;
                let enabled = match input.take(1)?[0] {
                    0 => false,
                    1 => true,
                    _ => return Err(invalid("invalid boolean")),
                };
                Self::OpenContext {
                    context,
                    seat,
                    enabled,
                }
            }
            Opcode::OpenConnection | Opcode::OpenAccess => {
                let requester = Requester {
                    pid: u32::from_be_bytes(input.take(4)?.try_into().unwrap()),
                    start_time: u64::from_be_bytes(input.take(8)?.try_into().unwrap()),
                };
                requester.validate()?;
                let len = u32::from_be_bytes(input.take(4)?.try_into().unwrap()) as usize;
                if len > MAX_PAYLOAD {
                    return Err(invalid("service payload exceeds limit"));
                }
                let payload = input.take(len)?.to_vec();
                if opcode == Opcode::OpenConnection {
                    Self::OpenConnection {
                        context,
                        requester,
                        payload,
                    }
                } else {
                    Self::OpenAccess {
                        context,
                        requester,
                        payload,
                    }
                }
            }
            Opcode::CloseAccess => Self::CloseAccess {
                context,
                access: input.id()?,
            },
            Opcode::EnableContext => Self::EnableContext(context),
            Opcode::DisableContext => Self::DisableContext(context),
            Opcode::CloseContext => Self::CloseContext(context),
        };
        if !input.0.is_empty() {
            return Err(invalid("trailing control data"));
        }
        Ok(operation)
    }
}
struct Decoder<'a>(&'a [u8]);
impl<'a> Decoder<'a> {
    fn take(&mut self, len: usize) -> io::Result<&'a [u8]> {
        if len > self.0.len() {
            return Err(invalid("truncated control data"));
        }
        let (value, rest) = self.0.split_at(len);
        self.0 = rest;
        Ok(value)
    }
    fn id(&mut self) -> io::Result<Uuid> {
        let id = Uuid::from_slice(self.take(16)?).map_err(|_| invalid("invalid UUID"))?;
        validate_id(id)?;
        Ok(id)
    }
}
pub fn validate_id(id: Uuid) -> io::Result<()> {
    if id.get_version_num() == 7 && id.get_variant() == uuid::Variant::RFC4122 {
        Ok(())
    } else {
        Err(invalid("expected UUIDv7"))
    }
}
pub fn validate_seat(seat: &str) -> io::Result<()> {
    // Names are metadata, never filesystem paths. No hardware whitelist.
    if seat.starts_with("seat") && seat.len() <= 255 && !seat.chars().any(char::is_control) {
        Ok(())
    } else {
        Err(invalid(
            "expected a seat-prefixed name of at most 255 UTF-8 bytes",
        ))
    }
}
fn invalid(text: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, text)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn operation_roundtrip_rejects_trailing_and_truncated_data() {
        let id = Uuid::now_v7();
        let operations = [
            Operation::OpenContext {
                context: id,
                seat: "seat/absent:空".into(),
                enabled: false,
            },
            Operation::OpenConnection {
                context: id,
                requester: Requester {
                    pid: 42,
                    start_time: 1,
                },
                payload: vec![],
            },
            Operation::OpenAccess {
                context: id,
                requester: Requester {
                    pid: 42,
                    start_time: 1,
                },
                payload: vec![1, 2],
            },
            Operation::CloseAccess {
                context: id,
                access: Uuid::now_v7(),
            },
            Operation::EnableContext(id),
            Operation::DisableContext(id),
            Operation::CloseContext(id),
        ];
        for operation in operations {
            let bytes = operation.encode().unwrap();
            assert_eq!(
                Operation::decode(operation.opcode(), &bytes).unwrap(),
                operation
            );
            for end in 0..bytes.len() {
                assert!(Operation::decode(operation.opcode(), &bytes[..end]).is_err());
            }
            let mut extra = bytes;
            extra.push(0);
            assert!(Operation::decode(operation.opcode(), &extra).is_err());
        }
    }
    #[test]
    fn headers_validate_before_payload_allocation() {
        let frame = Frame::request(1, &Operation::CloseContext(Uuid::now_v7())).unwrap();
        let header = frame.header().unwrap();
        assert_eq!(Header::decode(&header).unwrap().payload_len, 16);
        for index in [0, 4, 22, 28] {
            let mut bad = header;
            bad[index] ^= 1;
            assert!(Header::decode(&bad).is_err());
        }
        let mut bad = header;
        bad[16..20].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(Header::decode(&bad).is_err());
        let mut bad = header;
        bad[20..22].copy_from_slice(&1u16.to_be_bytes());
        assert!(Header::decode(&bad).is_err());
    }
    #[test]
    fn payload_limit_and_noncanonical_inputs() {
        assert!(validate_seat("seat").is_ok());
        assert!(validate_seat("seat.unknown").is_ok());
        assert!(validate_seat("other").is_err());
        assert!(validate_seat("seat\n").is_err());
        let op = Operation::OpenAccess {
            context: Uuid::now_v7(),
            requester: Requester {
                pid: 1,
                start_time: 1,
            },
            payload: vec![0; MAX_PAYLOAD + 1],
        };
        assert!(op.encode().is_err());
    }
}
