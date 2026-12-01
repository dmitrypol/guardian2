//! The RESP2 discovery service accepts bounded arrays of bulk strings.

use std::str::FromStr;

use anyhow::{Context, Result, ensure};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};

const MAX_ARGS: usize = 16;
const MAX_ARG_BYTES: usize = 4096;
const MAX_HEADER_BYTES: u64 = 32;

pub(super) enum Reply {
    Status(&'static str),
    Error(&'static str),
    Bulk(String),
    Array(Vec<Reply>),
    NullArray,
}

impl Reply {
    pub(super) fn encode(self, out: &mut Vec<u8>) {
        match self {
            Self::Status(s) => out.extend(format!("+{s}\r\n").bytes()),
            Self::Error(e) => out.extend(format!("-{e}\r\n").bytes()),
            Self::Bulk(s) => {
                out.extend(format!("${}\r\n", s.len()).bytes());
                out.extend(s.as_bytes());
                out.extend(b"\r\n");
            }
            Self::Array(values) => {
                out.extend(format!("*{}\r\n", values.len()).bytes());
                for value in values {
                    value.encode(out);
                }
            }
            Self::NullArray => out.extend(b"*-1\r\n"),
        }
    }
}

pub(super) async fn read_request<R: AsyncBufRead + Unpin>(reader: &mut R) -> Result<Vec<String>> {
    let count = length(reader, b'*').await?;
    ensure!((1..=MAX_ARGS).contains(&count), "invalid argument count");
    let mut args = Vec::with_capacity(count);
    for _ in 0..count {
        let size = length(reader, b'$').await?;
        ensure!(size <= MAX_ARG_BYTES, "oversized argument");
        let mut arg = vec![0; size];
        reader.read_exact(&mut arg).await?;
        let mut crlf = [0; 2];
        reader.read_exact(&mut crlf).await?;
        ensure!(&crlf == b"\r\n", "expected bulk string terminator");
        args.push(String::from_utf8(arg)?);
    }
    Ok(args)
}

async fn length<R: AsyncBufRead + Unpin>(reader: &mut R, prefix: u8) -> Result<usize> {
    let mut frame = Vec::new();
    reader
        .take(MAX_HEADER_BYTES)
        .read_until(b'\n', &mut frame)
        .await?;
    let digits = frame
        .strip_prefix(&[prefix])
        .and_then(|s| s.strip_suffix(b"\r\n"));
    let digits = digits.context("invalid RESP2 length header")?;
    ensure!(digits.iter().all(u8::is_ascii_digit), "invalid length");
    Ok(usize::from_str(str::from_utf8(digits)?)?)
}
