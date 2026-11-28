use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Another writer owns the log. Appends that were not acknowledged may or may not be in it.
    Fenced,
    /// The requested offset is below the first live offset.
    Trimmed {
        trim_before: u64,
    },
    /// Stored data failed validation.
    Corrupt(String),
    /// Object storage kept failing after all retries. Appends that were not acknowledged may or
    /// may not be in the log.
    Unavailable(String),
    /// A claim gave up because an earlier writer kept committing into the slot it tried to
    /// fence. That writer can still commit, and a later claim may succeed.
    Contended,
    InvalidArgument(&'static str),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Fenced => f.write_str("writer was fenced by a newer writer"),
            Error::Trimmed { trim_before } => {
                write!(f, "offset was trimmed, first live offset is {trim_before}")
            }
            Error::Corrupt(reason) => write!(f, "corrupt log data: {reason}"),
            Error::Unavailable(reason) => write!(f, "object storage unavailable: {reason}"),
            Error::Contended => f.write_str("an earlier writer kept committing during the claim"),
            Error::InvalidArgument(reason) => write!(f, "invalid argument: {reason}"),
        }
    }
}

impl std::error::Error for Error {}
