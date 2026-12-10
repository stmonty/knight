use std::fmt;

#[derive(Debug)]
pub enum Error {
    Invalid(String),
    NotFound,
    Gone(String),
    Conflict(String),
    Capacity(String),
    Unavailable(String),
    Internal(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(s) => write!(f, "invalid: {s}"),
            Self::NotFound => f.write_str("not found"),
            Self::Gone(s) => write!(f, "gone: {s}"),
            Self::Conflict(s) => write!(f, "conflict: {s}"),
            Self::Capacity(s) => write!(f, "capacity: {s}"),
            Self::Unavailable(s) => write!(f, "unavailable: {s}"),
            Self::Internal(s) => f.write_str(s),
        }
    }
}

impl std::error::Error for Error {}
