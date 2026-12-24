#[cfg(feature = "lz4")]
use crate::compression::lz4::Lz4HttpDecoder;
#[cfg(feature = "zstd")]
use crate::compression::zstd::ZstdHttpDecoder;
use crate::{
    error::{Error, Result},
    query_summary::QuerySummary,
};
use bstr::ByteSlice;
use bytes::{BufMut, Bytes};
use futures_util::stream::{self, Stream, TryStreamExt};
use http_body_util::BodyExt as _;
use hyper::header::CONTENT_ENCODING;
use hyper::{
    HeaderMap, StatusCode,
    body::{Body as _, Incoming},
};
use hyper_util::client::legacy::ResponseFuture as HyperResponseFuture;
use std::{
    future::{self, Future},
    pin::{Pin, pin},
    task::{Context, Poll},
};
use tracing::Instrument;

// === Response ===

pub(crate) enum Response {
    // Headers haven't been received yet.
    // `Box<_>` improves performance by reducing the size of the whole future.
    Waiting(ResponseFuture),
    // Headers have been received, streaming the body.
    Loading(Chunks),
}

pub(crate) type ResponseFuture =
    Pin<Box<dyn Future<Output = Result<(Chunks, Option<Box<QuerySummary>>)>> + Send>>;

impl Response {
    /// If `format` is set, the response fails when the server sends the data in another format.
    pub(crate) fn new(response: HyperResponseFuture, format: Option<ExpectedFormat>) -> Self {
        let span = tracing::info_span!(
            "response",
            otel.status_code = tracing::field::Empty,
            otel.status_description = tracing::field::Empty,
            error.type = tracing::field::Empty,
            db.response_code = tracing::field::Empty,
        );

        Self::Waiting(Box::pin(
            collect_response(response, format).instrument(span),
        ))
    }

    pub(crate) fn into_future(self) -> ResponseFuture {
        match self {
            Self::Waiting(future) => future,
            Self::Loading(_) => panic!("response is already streaming"),
        }
    }

    pub(crate) async fn finish(&mut self) -> Result<()> {
        let chunks = loop {
            match self {
                Self::Waiting(future) => {
                    let (chunks, _summary) = future.await?;
                    *self = Self::Loading(chunks);
                }
                Self::Loading(chunks) => break chunks,
            }
        };

        while chunks.try_next().await?.is_some() {}
        Ok(())
    }
}

async fn collect_response(
    response: HyperResponseFuture,
    format: Option<ExpectedFormat>,
) -> Result<(Chunks, Option<Box<QuerySummary>>)> {
    let (parts, body) = response.await?.into_parts();

    let status = parts.status;
    let exception_code = parts.headers.get("X-ClickHouse-Exception-Code");

    tracing::record_all!(
        tracing::Span::current(),
        // Note: not supposed to set `otel.status_code` unless an error occurs
        db.response.status_code = status.as_u16(),
    );

    if status == StatusCode::OK && exception_code.is_none() {
        if let Some(format) = format {
            check_format(&parts.headers, format)?;
        }

        let tag = parts
            .headers
            .get("X-ClickHouse-Exception-Tag")
            .map(|value| value.as_bytes().into());

        let summary = parts
            .headers
            .get("X-ClickHouse-Summary")
            .and_then(|v| v.to_str().ok())
            .and_then(QuerySummary::from_header)
            .map(Box::new); // More likely to be successful, start streaming.
        // It still can fail, but we'll handle it in `DetectDbException`.
        Ok((Chunks::new(body, &parts.headers, tag)?, summary))
    } else {
        // An instantly failed request.
        let error = collect_bad_response(
            status,
            exception_code
                .and_then(|value| value.to_str().ok())
                .map(|code| format!("Code: {code}")),
            body,
            parts.headers,
        )
        .await;

        error.record_in_current_span("response error");

        Err(error)
    }
}

#[cold]
#[inline(never)]
async fn collect_bad_response(
    status: StatusCode,
    exception_code: Option<String>,
    body: Incoming,
    headers: HeaderMap,
) -> Error {
    // Collect the whole body into one contiguous buffer to simplify handling.
    // Only network errors can occur here and we return them instead of status code
    // because it means the request can be repeated to get a more detailed error.
    //
    // TODO: we don't implement any length checks and a malicious peer (e.g. MITM)
    //       might make us consume arbitrary amounts of memory.
    let raw_bytes = match body.collect().await {
        Ok(collected) => collected.to_bytes(),
        // If we can't collect the body, return standardised reason for the status code.
        Err(_) => return Error::BadResponse(reason(status, exception_code)),
    };
    if raw_bytes.is_empty() {
        return Error::BadResponse(reason(status, exception_code));
    }

    // Try to decompress the body, because CH uses compression even for errors.
    let stream = stream::once(future::ready(Result::<_>::Ok(raw_bytes.slice(..))));
    let bytes = match Decompress::new(stream, &headers) {
        // We're collecting already fetched chunks, thus only decompression errors can
        // be here. If decompression is failed, we should try the raw body because
        // it can be sent without any compression if some proxy is used, which
        // typically know nothing about CH params.
        Ok(stream) => collect_bytes(stream.map_ok(|chunk| chunk.data))
            .await
            .unwrap_or(raw_bytes),
        Err(e) => {
            tracing::warn!("decompression error in collecting error-response: {e}");
            raw_bytes
        }
    };

    let reason = String::from_utf8(bytes.into())
        .map(|reason| reason.trim().into())
        // If we have a unreadable response, return standardised reason for the status code.
        .unwrap_or_else(|_| reason(status, exception_code));

    Error::BadResponse(reason)
}

async fn collect_bytes(stream: impl Stream<Item = Result<Bytes>>) -> Result<Bytes> {
    let mut stream = pin!(stream);

    let mut bytes = Vec::new();

    // TODO: avoid extra copying if there is only one chunk in the stream.
    while let Some(chunk) = stream.try_next().await? {
        bytes.put(chunk);
    }

    Ok(bytes.into())
}

fn reason(status: StatusCode, exception_code: Option<String>) -> String {
    exception_code.unwrap_or_else(|| {
        format!(
            "{} {}",
            status.as_str(),
            status.canonical_reason().unwrap_or("<unknown>"),
        )
    })
}

/// The format that a cursor can read, and the method that created the cursor.
#[derive(Clone, Copy)]
pub(crate) struct ExpectedFormat {
    pub(crate) method: &'static str,
    pub(crate) format: &'static str,
}

// A `FORMAT` clause in the query has priority over `default_format`, and a `default_format`
// setting from the user replaces the one that the cursor asks for. Either way the server can
// send the data in a format that the cursor cannot read.
fn check_format(headers: &HeaderMap, expected: ExpectedFormat) -> Result<()> {
    // The server sends no header for a statement without a result, and a proxy can remove it.
    let Some(format) = headers.get("X-ClickHouse-Format") else {
        return Ok(());
    };

    // The server accepts a format name in any case and sends the name as written in the query.
    if format
        .as_bytes()
        .eq_ignore_ascii_case(expected.format.as_bytes())
    {
        return Ok(());
    }

    let format = String::from_utf8_lossy(format.as_bytes());
    let ExpectedFormat {
        method,
        format: expected,
    } = expected;
    Err(Error::Other(
        format!(
            "the server sent the result in the `{format}` format, but `{method}` can read only \
             `{expected}`. Remove the `FORMAT` clause or the `default_format` setting, or use \
             `fetch_bytes()` to read the raw bytes"
        )
        .into(),
    ))
}

// === Chunks ===

pub(crate) struct Chunk {
    pub(crate) data: Bytes,
    pub(crate) net_size: usize,
}

// * Uses `Option<_>` to make this stream fused.
// * Uses `Box<_>` in order to reduce the size of cursors.
pub(crate) struct Chunks {
    inner: Option<Box<DetectDbException<Decompress<IncomingStream>>>>,
}

impl Chunks {
    fn new(
        stream: Incoming,
        headers: &HeaderMap,
        exception_tag: Option<Box<[u8]>>,
    ) -> Result<Self> {
        let stream = IncomingStream(stream);
        let stream = Decompress::new(stream, headers)?;
        let stream = DetectDbException {
            stream,
            exception_tag,
            pending_error: None,
        };
        Ok(Self {
            inner: Some(Box::new(stream)),
        })
    }

    pub(crate) fn empty() -> Self {
        Self { inner: None }
    }

    #[cfg(feature = "futures03")]
    pub(crate) fn is_terminated(&self) -> bool {
        self.inner.is_none()
    }
}

impl Stream for Chunks {
    type Item = Result<Chunk>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // We use `take()` to make the stream fused, including the case of panics.
        if let Some(mut stream) = self.inner.take() {
            let res = Pin::new(&mut stream).poll_next(cx);

            if matches!(res, Poll::Pending | Poll::Ready(Some(Ok(_)))) {
                self.inner = Some(stream);
            }

            res
        } else {
            Poll::Ready(None)
        }
    }

    // `size_hint()` is unimplemented because unused.
}

// === IncomingStream ===

// * Produces bytes from incoming data frames.
// * Skips trailer frames (CH doesn't use them for now).
// * Converts hyper errors to our own.
struct IncomingStream(Incoming);

impl Stream for IncomingStream {
    type Item = Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut incoming = Pin::new(&mut self.get_mut().0);

        loop {
            break match incoming.as_mut().poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(bytes) => Poll::Ready(Some(Ok(bytes))),
                    Err(_frame) => continue,
                },
                Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(err.into()))),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            };
        }
    }
}

// === Decompress ===
#[allow(clippy::large_enum_variant)] // the structure ultimately gets boxed in `Chunks`
enum Decompress<S> {
    Plain(S),
    #[cfg(feature = "lz4")]
    Lz4(Lz4HttpDecoder<S>),
    #[cfg(feature = "zstd")]
    Zstd(ZstdHttpDecoder<S>),
}

impl<S> Decompress<S> {
    fn new(stream: S, headers: &HeaderMap) -> Result<Self> {
        let Some(content_encoding) = headers.get(CONTENT_ENCODING) else {
            return Ok(Self::Plain(stream));
        };

        if content_encoding
            .as_bytes()
            .trim_ascii()
            .eq_ignore_ascii_case(b"zstd")
        {
            #[cfg(feature = "zstd")]
            return Ok(Self::Zstd(ZstdHttpDecoder::new(stream)));

            #[cfg(not(feature = "zstd"))]
            return Err(Error::decompression(
                "ClickHouse server or proxy returned `Content-Encoding: zstd` but the `zstd` feature of the `clickhouse` crate is not enabled",
            ));
        }

        if content_encoding
            .as_bytes()
            .trim_ascii()
            .eq_ignore_ascii_case(b"lz4")
        {
            #[cfg(feature = "lz4")]
            return Ok(Self::Lz4(Lz4HttpDecoder::new(stream)));

            #[cfg(not(feature = "lz4"))]
            return Err(Error::decompression(
                "ClickHouse server or proxy returned `Content-Encoding: lz4` but the `lz4` feature of the `clickhouse` crate is not enabled",
            ));
        }

        Err(Error::decompression(format!(
            "ClickHouse server or proxy returned unknown `Content-Encoding`: {content_encoding:?}"
        )))
    }
}

impl<S> Stream for Decompress<S>
where
    S: Stream<Item = Result<Bytes>> + Unpin,
{
    type Item = Result<Chunk>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match &mut *self {
            Self::Plain(stream) => Pin::new(stream)
                .poll_next(cx)
                .map_ok(|bytes| Chunk {
                    net_size: bytes.len(),
                    data: bytes,
                })
                .map_err(Into::into),
            #[cfg(feature = "lz4")]
            Self::Lz4(stream) => Pin::new(stream).poll_next(cx),
            #[cfg(feature = "zstd")]
            Self::Zstd(stream) => Pin::new(stream).poll_next(cx),
        }
    }
}

// === DetectDbException ===

struct DetectDbException<S> {
    stream: S,
    exception_tag: Option<Box<[u8]>>,
    pending_error: Option<Error>,
}

impl<S> Stream for DetectDbException<S>
where
    S: Stream<Item = Result<Chunk>> + Unpin,
{
    type Item = Result<Chunk>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(err) = self.pending_error.take() {
            return Poll::Ready(Some(Err(err)));
        }

        let res = Pin::new(&mut self.stream).poll_next(cx);

        if let Poll::Ready(Some(Ok(chunk))) = &res
            && let Some((data_len, err)) =
                extract_exception(&chunk.data, self.exception_tag.as_deref())
        {
            err.record_in_current_span("response error");

            if data_len == 0 {
                return Poll::Ready(Some(Err(err)));
            }

            // A chunk can hold the complete rows the server had not flushed yet followed by the
            // exception text. Emit those rows first, then fail on the next poll.
            self.pending_error = Some(err);
            return Poll::Ready(Some(Ok(Chunk {
                data: chunk.data.slice(..data_len),
                net_size: data_len,
            })));
        }

        res
    }
}

/// Returns the length of the data prefix and the error, if the chunk ends with an exception.
///
/// The prefix holds complete rows the server had not flushed before appending the exception
/// text, so it must still be handed to the caller instead of being dropped with the exception.
/// It does not include the `__exception__\r\n` marker that pre-25.11 servers write before an
/// old-format exception.
fn extract_exception(chunk: &[u8], tag: Option<&[u8]>) -> Option<(usize, Error)> {
    // 25.11 introduced a new exception tagging format that's incompatible with the previous
    // https://github.com/ClickHouse/clickhouse-rs/issues/359
    if let Some(tag) = tag {
        // A server that sent a tag writes exceptions only in the new format, so text in the data
        // that merely looks like an old exception must not end the stream.
        if !chunk.ends_with(b"__exception__\r\n") {
            return None;
        }

        let data_len = tagged_exception_start(chunk).unwrap_or(0);
        extract_exception_new(chunk, tag).map(|err| (data_len, err))
    } else {
        // Old-format exceptions end with the server version in parentheses:
        // `... (version 25.12.1.649 (official build))`, optionally followed by a final newline.
        // Requiring both closing parentheses instead of just the last one keeps an ordinary chunk
        // that merely ends with `)` out of the exception parser: `))` occurs in random data with
        // a probability of ~1.5*10^-5, which is still rare enough for a fast dirty check.
        //
        // The final `\n` may be missing when the exception is appended to unflushed data
        // (https://github.com/ClickHouse/clickhouse-rs/issues/538), hence the suffix is checked
        // without it.
        let without_newline = chunk.strip_suffix(b"\n").unwrap_or(chunk);
        if !without_newline.ends_with(b"))") {
            return None;
        }

        let (index, err) = extract_exception_old(chunk)?;
        // Pre-25.11 servers write `__exception__\r\n` before an old-format exception and do not
        // send an exception tag. The marker belongs to the exception, so it must not be returned
        // as data.
        let data_len = chunk[..index]
            .strip_suffix(b"__exception__\r\n")
            .map_or(index, <[u8]>::len);
        Some((data_len, err))
    }
}

/// Start of the `\r\n__exception__\r\n` frame when the chunk holds data followed by a
/// tagged exception. The marker at the very end of the chunk is the trailer of the exception
/// itself, so it is not considered a frame start.
fn tagged_exception_start(chunk: &[u8]) -> Option<usize> {
    const MARKER: &[u8] = b"\r\n__exception__\r\n";
    let search_end = chunk.len().checked_sub(MARKER.len())?;
    chunk[..search_end]
        .windows(MARKER.len())
        .position(|window| window == MARKER)
}

// Format:
// ```
//   <data>Code: <code>. DB::Exception: <desc> (version <version> (official build))\n
// ```
#[cold]
#[inline(never)]
fn extract_exception_old(chunk: &[u8]) -> Option<(usize, Error)> {
    let index = old_exception_start(chunk)?;

    if !(chunk[index..].contains_str(b"DB::") && chunk[index..].contains_str(b"Exception:")) {
        return None;
    }

    // Older servers terminate the message with `))\n`; the final `\n` can be missing when the
    // exception shares the chunk with data (https://github.com/ClickHouse/clickhouse-rs/issues/538).
    let end = chunk.len() - usize::from(chunk.ends_with(b"\n"));
    let exception = String::from_utf8_lossy(&chunk[index..end]);
    Some((index, Error::BadResponse(exception.into())))
}

/// Position of the last `Code: <number>.` marker that can start an old-format exception.
///
/// The marker is validated structurally rather than by a plain `Code:` search, so text in a
/// successful response that merely mentions `Code:` is not mistaken for an exception.
#[cold]
#[inline(never)]
fn old_exception_start(chunk: &[u8]) -> Option<usize> {
    let mut end = chunk.len();
    while let Some(index) = chunk[..end].rfind(b"Code:") {
        if is_exception_code_prefix(&chunk[index..]) {
            return Some(index);
        }

        end = index;
    }

    None
}

/// Whether `bytes` starts with the `Code: <number>.` prefix of a ClickHouse exception message.
fn is_exception_code_prefix(bytes: &[u8]) -> bool {
    let Some(rest) = bytes.strip_prefix(b"Code:") else {
        return false;
    };

    let rest = rest.strip_prefix(b" ").unwrap_or(rest);
    let digits = rest.iter().take_while(|byte| byte.is_ascii_digit()).count();
    digits > 0 && rest[digits..].starts_with(b".")
}

// https://github.com/ClickHouse/ClickHouse/blob/4eaa92852bac117e95f28abe61237b0257d939d6/src/Server/HTTP/WriteBufferFromHTTPServerResponse.cpp#L347-L357
#[cold]
#[inline(never)]
fn extract_exception_new(chunk: &[u8], tag: &[u8]) -> Option<Error> {
    // Strip the chunk backwards until we get to the `<message length>`
    let rem = chunk
        .strip_suffix(b"\r\n__exception__\r\n")?
        .strip_suffix(tag)?
        .strip_suffix(b" ")?;

    // `<message length>` is *NOT* 8 bytes, because it's actually an integer formatted as text:
    // https://github.com/ClickHouse/ClickHouse/blob/4eaa92852bac117e95f28abe61237b0257d939d6/src/Server/HTTP/WriteBufferFromHTTPServerResponse.cpp#L376
    //
    // This means we actually need to search for the `\n` that's added to terminate the message:
    // https://github.com/ClickHouse/ClickHouse/blob/4eaa92852bac117e95f28abe61237b0257d939d6/src/Server/HTTP/WriteBufferFromHTTPServerResponse.cpp#L373-L374
    let msg_len_start = rem.rfind(b"\n")? + 1;

    // `msg_len_start` should always be either in-bounds or just past the end
    let msg_len = match parse_msg_len(&rem[msg_len_start..]) {
        Ok(msg_len) => msg_len,
        // At this point we can be fairly certain we've found the exception tag,
        // so it's better to fail with an error than continue.
        Err(e) => return Some(e),
    };

    // Note: checked operations in case `msg_len` is incorrect
    let Some(msg) = msg_len_start
        .checked_sub(msg_len)
        .and_then(|msg_start| rem.get(msg_start..msg_len_start))
    else {
        return Some(Error::Other(
            format!("found exception tag in response but message length was invalid: {msg_len} (chunk len: {})", chunk.len())
                .into(),
        ));
    };

    // We shouldn't discard the exception message if it fails to validate as UTF-8
    Some(Error::BadResponse(
        String::from_utf8_lossy(msg).trim().into(),
    ))
}

// FIXME: this can be replaced with `usize::from_ascii()` when stable
// https://github.com/rust-lang/rust/issues/134821
fn parse_msg_len(len_bytes: &[u8]) -> Result<usize, Error> {
    let len_utf8 = str::from_utf8(len_bytes).map_err(|e| {
        Error::Other(
            format!("found exception tag in response but failed to parse message length: {e}")
                .into(),
        )
    })?;

    len_utf8.parse().map_err(|e| {
        Error::Other(
            format!("found exception tag in response but failed to parse message length {len_utf8:?}: {e}")
                .into(),
        )
    })
}

#[test]
fn it_checks_format() {
    let headers = |format: &'static str| {
        let mut headers = HeaderMap::new();
        headers.insert("X-ClickHouse-Format", format.parse().unwrap());
        headers
    };

    let row_binary = ExpectedFormat {
        method: "fetch()",
        format: "RowBinary",
    };
    let native = ExpectedFormat {
        method: "fetch_native()",
        format: "Native",
    };

    assert!(check_format(&HeaderMap::new(), row_binary).is_ok());
    assert!(check_format(&headers("RowBinary"), row_binary).is_ok());
    assert!(check_format(&headers("rowbinary"), row_binary).is_ok());
    assert!(check_format(&headers("Native"), native).is_ok());

    for (format, expected) in [
        ("JSONEachRow", row_binary),
        ("Null", row_binary),
        ("RowBinaryWithNamesAndTypes", row_binary),
        ("JSONEachRow", native),
        ("RowBinary", native),
    ] {
        let err = check_format(&headers(format), expected).unwrap_err();
        assert_eq!(
            err.to_string(),
            format!(
                "the server sent the result in the `{format}` format, but `{}` can read only \
                 `{}`. Remove the `FORMAT` clause or the `default_format` setting, or use \
                 `fetch_bytes()` to read the raw bytes",
                expected.method, expected.format
            )
        );
    }
}

#[test]
fn it_extracts_exception_old() {
    let errors = [
        "Code: 159. DB::Exception: Timeout exceeded: elapsed 1.2 seconds, maximum: 0.1. (TIMEOUT_EXCEEDED) (version 24.10.1.2812 (official build))",
        "Code: 210. DB::NetException: I/O error: Broken pipe, while writing to socket (127.0.0.1:9000 -> 127.0.0.1:54646). (NETWORK_ERROR) (version 23.8.8.20 (official build))",
    ];

    for error in errors {
        let chunk = format!("{error}\n");
        let (_, err) =
            extract_exception(chunk.as_bytes(), None).expect("failed to extract exception");
        assert_eq!(err.to_string(), format!("bad response: {error}"));
    }
}

#[test]
fn it_extracts_exception_new() {
    let tag = b"rnywyenlaeqynhmu";
    let chunk = b"\r\n__exception__\r\nrnywyenlaeqynhmu\r\nCode: 159. DB::Exception: Timeout exceeded: elapsed 126.147987 ms, maximum: 100 ms. (TIMEOUT_EXCEEDED) (version 25.12.1.649 (official build))\n142 rnywyenlaeqynhmu\r\n__exception__\r\n";
    let error = "Code: 159. DB::Exception: Timeout exceeded: elapsed 126.147987 ms, maximum: 100 ms. (TIMEOUT_EXCEEDED) (version 25.12.1.649 (official build))";

    let (_, err) = extract_exception(chunk, Some(tag)).expect("failed to extract exception");
    assert_eq!(err.to_string(), format!("bad response: {error}"));
}

#[test]
fn it_ignores_old_exception_text_when_tagged() {
    // A string column can end a chunk with text shaped like an old-format exception.
    let chunk = b"\x05helloCode: 202. DB::Exception: Too many simultaneous queries. (TOO_MANY_SIMULTANEOUS_QUERIES) (version 25.12.1.649 (official build))\n";

    assert!(extract_exception(chunk, Some(b"rnywyenlaeqynhmu")).is_none());
    assert!(extract_exception(chunk, None).is_some());
}

#[test]
fn it_keeps_data_sharing_a_chunk_with_an_old_exception() {
    let error = "Code: 159. DB::Exception: Timeout exceeded: elapsed 1.2 seconds, maximum: 0.1. (TIMEOUT_EXCEEDED) (version 24.10.1.2812 (official build))";
    let data = b"\x05hello\x06world";
    let mut chunk = data.to_vec();
    chunk.extend_from_slice(error.as_bytes());
    chunk.push(b'\n');

    let (data_len, err) = extract_exception(&chunk, None).expect("failed to extract exception");
    assert_eq!(data_len, data.len());
    assert_eq!(err.to_string(), format!("bad response: {error}"));
}

#[test]
fn it_extracts_an_old_exception_without_a_trailing_newline() {
    // The server may append the exception to unflushed data without a final newline (#538).
    let error = "Code: 159. DB::Exception: Timeout exceeded: elapsed 1.2 seconds, maximum: 0.1. (TIMEOUT_EXCEEDED) (version 24.10.1.2812 (official build))";
    let data = b"\x05hello";
    let mut chunk = data.to_vec();
    chunk.extend_from_slice(error.as_bytes());

    let (data_len, err) = extract_exception(&chunk, None).expect("failed to extract exception");
    assert_eq!(data_len, data.len());
    assert_eq!(err.to_string(), format!("bad response: {error}"));
}

#[test]
fn it_keeps_data_sharing_a_chunk_with_a_tagged_exception() {
    let tag = b"rnywyenlaeqynhmu";
    let frame = b"\r\n__exception__\r\nrnywyenlaeqynhmu\r\nCode: 159. DB::Exception: Timeout exceeded: elapsed 126.147987 ms, maximum: 100 ms. (TIMEOUT_EXCEEDED) (version 25.12.1.649 (official build))\n142 rnywyenlaeqynhmu\r\n__exception__\r\n";
    let error = "Code: 159. DB::Exception: Timeout exceeded: elapsed 126.147987 ms, maximum: 100 ms. (TIMEOUT_EXCEEDED) (version 25.12.1.649 (official build))";
    let data = b"\x05hello\x06world";
    let mut chunk = data.to_vec();
    chunk.extend_from_slice(frame);

    let (data_len, err) =
        extract_exception(&chunk, Some(tag)).expect("failed to extract exception");
    assert_eq!(data_len, data.len());
    assert_eq!(err.to_string(), format!("bad response: {error}"));
}

#[test]
fn detect_db_exception_streams_data_before_the_error() {
    use futures_util::StreamExt as _;

    let error = "Code: 159. DB::Exception: Timeout exceeded: elapsed 1.2 seconds, maximum: 0.1. (TIMEOUT_EXCEEDED) (version 24.10.1.2812 (official build))";
    let mut bytes = b"\x05hello\x06world".to_vec();
    bytes.extend_from_slice(error.as_bytes());
    bytes.push(b'\n');
    let net_size = bytes.len();

    let stream = DetectDbException {
        stream: stream::iter(vec![Ok(Chunk {
            data: Bytes::from(bytes),
            net_size,
        })]),
        exception_tag: None,
        pending_error: None,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("failed to build the runtime");
    rt.block_on(async {
        let mut stream = Box::pin(stream);

        let data = match stream.next().await {
            Some(Ok(data)) => data,
            _ => panic!("expected the data that shares the chunk with the exception"),
        };
        assert_eq!(&data.data[..], b"\x05hello\x06world");

        let err = match stream.next().await {
            Some(Err(err)) => err,
            _ => panic!("expected the exception"),
        };
        assert_eq!(err.to_string(), format!("bad response: {error}"));

        assert!(stream.next().await.is_none());
    });
}

#[test]
fn it_ignores_data_ending_with_a_single_parenthesis() {
    // An untagged chunk that ends with a single `)` is not an exception candidate, even when it
    // contains text shaped like an old-format exception (#541 review: overly broad suffix check).
    let mut chunk = b"\x05hello".to_vec();
    chunk.extend_from_slice(
        b"Code: 202. DB::Exception: Too many simultaneous queries. (TOO_MANY_SIMULTANEOUS_QUERIES)",
    );
    assert!(extract_exception(&chunk, None).is_none());

    // `))` alone is not enough either: the chunk must also contain a structured exception.
    let mut chunk = b"\x05hello".to_vec();
    chunk.extend_from_slice(b"\x06world))");
    assert!(extract_exception(&chunk, None).is_none());
}

#[test]
fn detect_db_exception_passes_through_data_ending_with_a_parenthesis() {
    use futures_util::StreamExt as _;

    // A successful response must not be truncated just because a chunk ends with `)` and
    // happens to contain exception-looking text.
    let bytes: &'static [u8] =
        b"\x05helloCode: 202. DB::Exception: Too many simultaneous queries. (TOO_MANY_SIMULTANEOUS_QUERIES)";
    let net_size = bytes.len();

    let stream = DetectDbException {
        stream: stream::iter(vec![Ok(Chunk {
            data: Bytes::from_static(bytes),
            net_size,
        })]),
        exception_tag: None,
        pending_error: None,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("failed to build the runtime");
    rt.block_on(async {
        let mut stream = Box::pin(stream);

        let data = match stream.next().await {
            Some(Ok(data)) => data,
            _ => panic!("expected the data to be passed through unchanged"),
        };
        assert_eq!(&data.data[..], bytes);
        assert_eq!(data.net_size, net_size);

        assert!(stream.next().await.is_none());
    });
}

#[test]
fn detect_db_exception_streams_data_before_an_old_exception_without_a_newline() {
    use futures_util::StreamExt as _;

    let error = "Code: 159. DB::Exception: Timeout exceeded: elapsed 1.2 seconds, maximum: 0.1. (TIMEOUT_EXCEEDED) (version 24.10.1.2812 (official build))";
    let mut bytes = b"\x05hello\x06world".to_vec();
    bytes.extend_from_slice(error.as_bytes());
    let net_size = bytes.len();

    let stream = DetectDbException {
        stream: stream::iter(vec![Ok(Chunk {
            data: Bytes::from(bytes),
            net_size,
        })]),
        exception_tag: None,
        pending_error: None,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("failed to build the runtime");
    rt.block_on(async {
        let mut stream = Box::pin(stream);

        let data = match stream.next().await {
            Some(Ok(data)) => data,
            _ => panic!("expected the data that shares the chunk with the exception"),
        };
        assert_eq!(&data.data[..], b"\x05hello\x06world");

        let err = match stream.next().await {
            Some(Err(err)) => err,
            _ => panic!("expected the exception"),
        };
        assert_eq!(err.to_string(), format!("bad response: {error}"));

        assert!(stream.next().await.is_none());
    });
}

#[test]
fn it_strips_the_25_8_exception_marker_from_the_data_prefix() {
    // Pre-25.11 servers (for example 25.8) write `__exception__\r\n` before an old-format
    // exception and do not send `X-ClickHouse-Exception-Tag`. The marker is part of the
    // exception, so it must not be returned as data: `fetch::<u64>()` would decode it as an
    // extra row.
    let error = "Code: 395. DB::Exception: boom (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 25.8.33.6 (official build))";

    let mut chunk = b"__exception__\r\n".to_vec();
    chunk.extend_from_slice(error.as_bytes());
    chunk.push(b'\n');

    let (data_len, err) = extract_exception(&chunk, None).expect("failed to extract exception");
    assert_eq!(data_len, 0);
    assert_eq!(err.to_string(), format!("bad response: {error}"));

    // Only the marker is removed from the prefix; complete rows before it must stay.
    let data = b"\x05hello\x06world";
    let mut chunk = data.to_vec();
    chunk.extend_from_slice(b"__exception__\r\n");
    chunk.extend_from_slice(error.as_bytes());
    chunk.push(b'\n');

    let (data_len, err) = extract_exception(&chunk, None).expect("failed to extract exception");
    assert_eq!(data_len, data.len());
    assert_eq!(&chunk[..data_len], data);
    assert_eq!(err.to_string(), format!("bad response: {error}"));
}

#[test]
fn it_detects_an_old_exception_that_contains_code_colon_in_the_message() {
    // `throwIf(number = 500000, 'Code: none')` on 25.8: the last `Code:` in the chunk is
    // inside the message and has no `DB::` after it. The parser must skip it and find `Code: 395.`.
    let error = "Code: 395. DB::Exception: Code: none: while executing 'FUNCTION throwIf(equals(__table1.number, 500000_UInt32) :: 0, 'Code: none'_String :: 2) -> throwIf(equals(__table1.number, 500000_UInt32), 'Code: none'_String) UInt8 : 1'. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 25.8.33.6 (official build))";
    let data = b"\x05hello\x06world";
    let mut chunk = data.to_vec();
    chunk.extend_from_slice(b"__exception__\r\n");
    chunk.extend_from_slice(error.as_bytes());
    chunk.push(b'\n');

    let (data_len, err) = extract_exception(&chunk, None).expect("failed to extract exception");
    assert_eq!(data_len, data.len());
    assert_eq!(err.to_string(), format!("bad response: {error}"));
}

#[test]
fn it_recognizes_only_structured_exception_code_prefixes() {
    assert!(is_exception_code_prefix(b"Code: 395. DB::Exception: boom"));
    assert!(is_exception_code_prefix(b"Code:395. DB::Exception: boom"));
    assert!(is_exception_code_prefix(b"Code: 0. DB::Exception: boom"));
    assert!(!is_exception_code_prefix(b"Code: none. DB::"));
    assert!(!is_exception_code_prefix(b"Code: none"));
    assert!(!is_exception_code_prefix(b"Code: . DB::"));
    assert!(!is_exception_code_prefix(b"Code: 395 DB::"));
    assert!(!is_exception_code_prefix(b"Code: 395x. DB::"));
    assert!(!is_exception_code_prefix(b"Code:"));
}

#[test]
fn it_does_not_treat_data_containing_code_colon_as_an_exception() {
    // A successful chunk that ends with `))` and contains `Code:` text is not an exception.
    let mut chunk = b"\x05hello\x06world".to_vec();
    chunk.extend_from_slice(b"Code: 123. not a DB exception))");
    assert!(extract_exception(&chunk, None).is_none());

    // A `Code:` without a numeric code is never an exception marker, even when the text after
    // it looks like the rest of an exception message.
    let mut chunk = b"\x05hello".to_vec();
    chunk.extend_from_slice(b"Code: none DB::Exception: not a server prefix))");
    assert!(extract_exception(&chunk, None).is_none());
}

#[test]
fn detect_db_exception_does_not_emit_the_25_8_exception_marker_as_data() {
    use futures_util::StreamExt as _;

    let error = "Code: 395. DB::Exception: boom (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 25.8.33.6 (official build))";
    let mut bytes = b"__exception__\r\n".to_vec();
    bytes.extend_from_slice(error.as_bytes());
    bytes.push(b'\n');
    let net_size = bytes.len();

    let stream = DetectDbException {
        stream: stream::iter(vec![Ok(Chunk {
            data: Bytes::from(bytes),
            net_size,
        })]),
        exception_tag: None,
        pending_error: None,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("failed to build the runtime");
    rt.block_on(async {
        let mut stream = Box::pin(stream);

        let err = match stream.next().await {
            Some(Err(err)) => err,
            _ => panic!("expected the exception without a preliminary data chunk"),
        };
        assert_eq!(err.to_string(), format!("bad response: {error}"));
        assert!(stream.next().await.is_none());
    });
}
