use crate::headers::{with_authentication, with_request_headers};
use crate::{
    Client, Compression,
    error::{Error, Result},
    request_body::{ChunkSender, RequestBody, UnreadChunks},
    response::Response,
    settings,
};
use bytes::{Bytes, BytesMut};
use hyper::{self, Request};
use std::ops::ControlFlow;
use std::task::{Context, Poll, ready};
use std::{cmp, future::Future, io, mem, panic, pin::Pin, time::Duration};
use tokio::io::AsyncWrite;
use tokio::{
    task::JoinHandle,
    time::{Instant, Sleep},
};
use url::Url;

#[cfg(any(feature = "lz4", feature = "zstd"))]
pub use compression::CompressedData;

// The desired max frame size.
const BUFFER_SIZE: usize = 256 * 1024;

/// Performs one `INSERT`, sending pre-formatted data.
///
/// The [`InsertFormatted::end`] method must be called to finalize the `INSERT`.
/// Otherwise, the whole `INSERT` will be aborted.
///
/// Rows are sent progressively to spread network load.
///
/// # Note: Not Validated
/// Unlike [`Insert`][crate::insert::Insert] and [`Inserter`][crate::inserter::Inserter],
/// this does not perform any validation on the submitted data.
///
/// Only the use of self-describing formats (e.g. CSV, TabSeparated, JSON) is recommended.
///
/// See the [list of supported formats](https://clickhouse.com/docs/interfaces/formats)
/// for details.
#[must_use]
pub struct InsertFormatted {
    state: InsertState,
    #[cfg(any(feature = "lz4", feature = "zstd"))]
    compression: Compression,
    send_timeout: Option<Timeout>,
    end_timeout: Option<Timeout>,
    // Use boxed `Sleep` to reuse a timer entry, it improves performance.
    // Also, `tokio::time::timeout()` significantly increases a future's size.
    sleep: Option<Pin<Box<Sleep>>>,
    span: tracing::Span,
    /// `true` if data did not get to the server: a write, flush or send failed because
    /// the request ended, or the request ended before the request body read a chunk.
    /// Then [`InsertFormatted::end()`] fails, also if the server replied with a success.
    incomplete: bool,
    /// `true` after the first poll of `end()`.
    end_started: bool,
}

struct Timeout {
    duration: Duration,
    is_set: bool,
}

enum InsertState {
    NotStarted {
        client: Box<Client>,
        sql: String,
    },
    Active {
        sender: ChunkSender,
        handle: JoinHandle<Result<()>>,
        sent_bytes: u64,
        encoded_bytes: u64,
    },
    Terminated {
        handle: JoinHandle<Result<()>>,
        unread: UnreadChunks,
    },
    Completed,
}

impl InsertState {
    #[inline(always)]
    fn is_not_started(&self) -> bool {
        matches!(self, Self::NotStarted { .. })
    }

    fn sender(&mut self) -> Option<&mut ChunkSender> {
        match self {
            InsertState::Active { sender, .. } => Some(sender),
            _ => None,
        }
    }

    fn handle(&mut self) -> Option<&mut JoinHandle<Result<()>>> {
        match self {
            InsertState::Active { handle, .. } | InsertState::Terminated { handle, .. } => {
                Some(handle)
            }
            _ => None,
        }
    }

    fn unread(&self) -> Option<&UnreadChunks> {
        match self {
            InsertState::Active { sender, .. } => Some(sender.unread()),
            InsertState::Terminated { unread, .. } => Some(unread),
            _ => None,
        }
    }

    fn client_with_sql(&self) -> Option<(&Client, &str)> {
        match self {
            InsertState::NotStarted { client, sql } => Some((client, sql)),
            _ => None,
        }
    }

    fn expect_client(&self) -> &Client {
        let Self::NotStarted { client, .. } = self else {
            panic!("cannot access client settings while an insert is in-progress")
        };

        client
    }

    #[inline]
    fn expect_client_mut(&mut self) -> &mut Client {
        let Self::NotStarted { client, .. } = self else {
            panic!("cannot modify client settings while an insert is in-progress")
        };

        client
    }

    fn terminated(&mut self, span: &tracing::Span) {
        match mem::replace(self, InsertState::Completed) {
            InsertState::NotStarted { .. } | InsertState::Completed => (),
            InsertState::Active {
                handle,
                sender,
                sent_bytes,
                encoded_bytes,
            } => {
                *self = InsertState::Terminated {
                    handle,
                    unread: sender.unread().clone(),
                };

                tracing::record_all!(
                    span,
                    clickhouse.request.sent_bytes = sent_bytes,
                    clickhouse.request.encoded_bytes = encoded_bytes,
                );
            }
            InsertState::Terminated { handle, unread } => {
                *self = InsertState::Terminated { handle, unread };
            }
        }
    }
}

impl InsertFormatted {
    pub(crate) fn new(client: &Client, sql: String, collection_name: Option<&str>) -> Self {
        // https://opentelemetry.io/docs/specs/semconv/db/sql/
        // TODO: write our own Semantic Conventions for ClickHouse
        Self {
            span: tracing::info_span!(
                "clickhouse.insert",
                // OTel conventional fields
                // Note that `Empty` or `Option::None` fields are not reported,
                // so we can avoid adding noise to logs when the `opentelemetry` feature is disabled.
                otel.status_code = tracing::field::Empty,
                otel.kind = cfg!(feature = "opentelemetry").then_some("client"),
                error.type = tracing::field::Empty,
                db.system.name = cfg!(feature = "opentelemetry").then_some("clickhouse"),
                // Only log full query text at TRACE level
                // Important that this is taken before client-side parameters are populated
                // FIXME: we can't use `enabled!` due to https://github.com/tokio-rs/tracing/issues/2448
                // but we don't want to log the full query at all verbosity levels.
                // db.query.text = tracing::enabled!(tracing::Level::TRACE).then_some(&sql),
                // TODO: generate summary
                db.query.summary = tracing::field::Empty,
                db.operation.name = "INSERT",
                db.collection.name = collection_name,
                // ClickHouse-specific extension fields
                clickhouse.request.session_id = client.get_setting(settings::SESSION_ID),
                clickhouse.request.query_id = client.get_setting(settings::QUERY_ID),
                clickhouse.request.sent_rows = tracing::field::Empty,
                clickhouse.request.sent_bytes = tracing::field::Empty,
                clickhouse.request.encoded_bytes = tracing::field::Empty,
            ),
            state: InsertState::NotStarted {
                client: Box::new(client.clone()),
                sql,
            },
            #[cfg(any(feature = "lz4", feature = "zstd"))]
            compression: client.compression,
            send_timeout: None,
            end_timeout: None,
            sleep: None,
            incomplete: false,
            end_started: false,
        }
    }

    /// Sets timeouts for different operations.
    ///
    /// `send_timeout` restricts time on sending a data chunk to a socket.
    /// `None` disables the timeout, it's a default.
    /// It's roughly equivalent to `tokio::time::timeout(insert.write(...))`.
    ///
    /// `end_timeout` restricts time on waiting for a response from the CH
    /// server. Thus, it includes all work needed to handle `INSERT` by the
    /// CH server, e.g. handling all materialized views and so on.
    /// `None` disables the timeout, it's a default.
    /// It's roughly equivalent to `tokio::time::timeout(insert.end(...))`.
    ///
    /// These timeouts are much more performant (~x10) than wrapping `write()`
    /// and `end()` calls into `tokio::time::timeout()`.
    pub fn with_timeouts(
        mut self,
        send_timeout: Option<Duration>,
        end_timeout: Option<Duration>,
    ) -> Self {
        self.set_timeouts(send_timeout, end_timeout);
        self
    }

    /// Configure the [roles] to use when executing `INSERT` statements.
    ///
    /// Overrides any roles previously set by this method, [`InsertFormatted::with_setting`],
    /// [`Client::with_roles`] or [`Client::with_setting`].
    ///
    /// An empty iterator may be passed to clear the set roles.
    ///
    /// [roles]: https://clickhouse.com/docs/operations/access-rights#role-management
    ///
    /// # Panics
    /// If called after the request is started, e.g., after [`InsertFormatted::send`].
    pub fn with_roles(mut self, roles: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.state.expect_client_mut().set_roles(roles);
        self
    }

    /// Clear any explicit [roles] previously set on this `Insert` or inherited from [`Client`].
    ///
    /// Overrides any roles previously set by [`InsertFormatted::with_roles`], [`InsertFormatted::with_setting`],
    /// [`Client::with_roles`] or [`Client::with_setting`].
    ///
    /// [roles]: https://clickhouse.com/docs/operations/access-rights#role-management
    ///
    /// # Panics
    /// If called after the request is started, e.g., after [`InsertFormatted::send`].
    pub fn with_default_roles(mut self) -> Self {
        self.state.expect_client_mut().clear_roles();
        self
    }

    /// Similar to [`Client::with_option`], but for this particular INSERT
    /// statement only.
    ///
    /// # Panics
    /// If called after the request is started, e.g., after [`InsertFormatted::send`].
    #[track_caller]
    #[deprecated(since = "0.14.3", note = "please use `with_setting` instead")]
    pub fn with_option(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.state.expect_client_mut().set_setting(name, value);
        self
    }

    /// Similar to [`Client::with_setting`], but for this particular INSERT
    /// statement only.
    ///
    /// # Panics
    /// If called after the request is started, e.g., after [`InsertFormatted::send`].
    #[track_caller]
    pub fn with_setting(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.state.expect_client_mut().set_setting(name, value);
        self
    }

    /// Similar to [`Client::with_product_info()`], but for this `INSERT` statement only.
    ///
    /// # Panics
    /// If called after the request is started, e.g., after [`InsertFormatted::send`].
    pub fn with_product_info(
        mut self,
        product_name: impl Into<String>,
        product_version: impl Into<String>,
    ) -> Self {
        self.state
            .expect_client_mut()
            .add_product_info(product_name.into(), product_version.into());
        self
    }

    /// NOTE: not meant for general use; prefer `.with_product_info()`.
    /// Used in `clickhouse-ext-arrow` to track Arrow adoption.
    /// A separate method is necessary to ensure this doesn't end up ahead of the end-user's
    /// product info in the user agent string.
    #[doc(hidden)]
    pub fn with_stack_product_info(
        mut self,
        product_name: impl Into<String>,
        product_version: impl Into<String>,
    ) -> Self {
        self.state
            .expect_client_mut()
            .add_stack_product_info(product_name.into(), product_version.into());
        self
    }

    pub(crate) fn expect_client(&self) -> &Client {
        self.state.expect_client()
    }

    pub(crate) fn expect_client_mut(&mut self) -> &mut Client {
        self.state.expect_client_mut()
    }

    pub(crate) fn set_timeouts(
        &mut self,
        send_timeout: Option<Duration>,
        end_timeout: Option<Duration>,
    ) {
        self.send_timeout = Timeout::new_opt(send_timeout);
        self.end_timeout = Timeout::new_opt(end_timeout);
    }

    pub(crate) fn span(&self) -> &tracing::Span {
        &self.span
    }

    /// Wrap this `InsertFormatted` with a buffer of a default size.
    ///
    /// The returned type also implements [`AsyncWrite`].
    ///
    /// To set the capacity, use [`Self::buffered_with_capacity()`].
    pub fn buffered(self) -> BufInsertFormatted {
        self.buffered_with_capacity(BUFFER_SIZE)
    }

    /// Wrap this `InsertFormatted` with a buffer of a given size.
    ///
    /// The returned type also implements [`AsyncWrite`].
    ///
    /// If `capacity == 0`, the buffer is flushed between every write regardless of size.
    pub fn buffered_with_capacity(self, capacity: usize) -> BufInsertFormatted {
        BufInsertFormatted::new(self, capacity)
    }

    /// Send a chunk of data.
    ///
    /// If compression is enabled, the data is compressed first.
    ///
    /// To pre-compress the data, use [`Self::send_compressed()`] instead.
    ///
    /// # Note: Unbuffered
    /// This immediately compresses and queues the data to be sent on the connection
    /// without waiting for more chunks. For best performance, chunks should not be too small.
    ///
    /// Use [`Self::buffered()`] for a buffered implementation which also implements [`AsyncWrite`].
    pub async fn send(&mut self, data: Bytes) -> Result<()> {
        let original_size = to_u64_saturating(data.len());

        #[cfg(any(feature = "lz4", feature = "zstd"))]
        let data = if self.compression.is_enabled() {
            CompressedData::new(&data, self.compression)?.compressed
        } else {
            data
        };

        self.send_inner(data, original_size).await
    }

    async fn send_inner(&mut self, mut data: Bytes, original_size: u64) -> Result<()> {
        if self.state.is_not_started() {
            self.init_request()?;
        }

        // Without data, there is nothing to send and nothing that can get lost:
        // `end()` returns the result of the insert. hyper also does not send an empty chunk.
        // After the request ended, return its error, if there is one.
        if original_size == 0 {
            return std::future::poll_fn(|cx| self.poll_empty_send(cx)).await;
        }

        std::future::poll_fn(move |cx| {
            loop {
                // Potentially cheaper than cloning `data` which touches the refcount
                match self.try_send(mem::take(&mut data), original_size) {
                    ControlFlow::Break(Ok(())) => return Poll::Ready(Ok(())),
                    ControlFlow::Break(Err(_)) => {
                        // If the channel is closed, we should return the actual error
                        return self.poll_closed(cx).map(Err);
                    }
                    ControlFlow::Continue(unsent) => {
                        data = unsent;
                        // Shorter code-path if we just try to send the data first
                        ready!(self.poll_ready(cx))?;
                    }
                }
            }
        })
        .await
    }

    /// Sends nothing. After the request ended, returns the error of the response.
    /// A success of the response stays the result of [`Self::end()`].
    fn poll_empty_send(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        if self.incomplete {
            return self.poll_closed(cx).map(Err);
        }

        if !self.is_closed() {
            return Poll::Ready(Ok(()));
        }

        let res = ready!(self.poll_wait_handle(cx));
        // `poll_wait_handle()` took the response, so `end()` cannot return its error again.
        self.incomplete |= res.is_err();
        Poll::Ready(res)
    }

    #[inline]
    pub(crate) fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        if self.state.is_not_started() {
            self.init_request()?;
        }

        let Some(sender) = self.state.sender() else {
            return Poll::Ready(Err(Error::Network("channel closed".into())));
        };

        match sender.poll_ready(cx) {
            Poll::Ready(true) => {
                Timeout::reset_opt(self.send_timeout.as_mut());
                Poll::Ready(Ok(()))
            }
            Poll::Ready(false) => self.poll_closed(cx).map(Err),
            Poll::Pending => {
                ready!(Timeout::poll_opt(
                    self.send_timeout.as_mut(),
                    &mut self.sleep,
                    cx
                ));
                self.abort();
                Poll::Ready(Err(Error::TimedOut))
            }
        }
    }

    /// Returns `true` if the channel closed before [`Self::end()`], or if the insert is incomplete.
    #[inline(always)]
    pub(crate) fn is_closed(&self) -> bool {
        self.incomplete
            || matches!(&self.state, InsertState::Active { sender, .. } if sender.is_closed())
    }

    /// Call when data cannot be sent because the channel is closed.
    ///
    /// Returns the error of the response, or `Network("channel closed")` if the response
    /// is a success. Then the insert is incomplete: also [`Self::end()`] returns an error.
    /// If the caller drops its future before this returns, the insert is not incomplete:
    /// the caller did not give its data to the insert.
    pub(crate) fn poll_closed(&mut self, cx: &mut Context<'_>) -> Poll<Error> {
        // The request has ended, e.g. the server replied with an error
        // before it read the whole body. Return that error if there is one.
        let res = ready!(self.poll_wait_handle(cx));
        self.incomplete = true;
        Poll::Ready(
            res.err()
                .unwrap_or_else(|| Error::Network("channel closed".into())),
        )
    }

    #[inline(always)]
    pub(crate) fn try_send(
        &mut self,
        bytes: Bytes,
        original_size: u64,
    ) -> ControlFlow<Result<()>, Bytes> {
        let InsertState::Active {
            sender,
            sent_bytes,
            encoded_bytes,
            ..
        } = &mut self.state
        else {
            return ControlFlow::Break(Err(Error::Network("channel closed".into())));
        };

        let send_size = bytes.len();

        sender.try_send(bytes).map_break(|res| match res {
            Ok(()) => {
                *sent_bytes += to_u64_saturating(send_size);
                *encoded_bytes += original_size;
                Ok(())
            }
            Err(e) => Err(Error::Network(e.into())),
        })
    }

    /// Ends `INSERT`, the server starts processing the data.
    ///
    /// Succeeds if the server returns 200, that means the `INSERT` was handled
    /// successfully, including all materialized views and quorum writes.
    ///
    /// The server can return 200 before it reads all of the data, for example to
    /// `INSERT ... SELECT ... FROM input() LIMIT 1`. Then this returns `Network("channel closed")`
    /// if a chunk did not leave the client's channel, or if a write or send failed because
    /// the request ended. The client cannot know if the server got all bytes of a chunk
    /// that left the channel.
    ///
    /// NOTE: If this isn't called, the whole `INSERT` is aborted.
    pub async fn end(mut self) -> Result<()> {
        std::future::poll_fn(|cx| self.poll_end(cx)).await
    }

    pub(crate) fn poll_end(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        self.start_end();

        // If data could not be sent, the server did not get all of the data.
        // Return an error, also if the response is a success.
        if self.incomplete {
            return self.poll_closed(cx).map(Err);
        }

        self.state.terminated(&self.span);
        self.poll_wait_handle(cx)
    }

    /// Starts `end_timeout` at the first poll of `end()`.
    fn start_end(&mut self) {
        if !self.end_started {
            self.end_started = true;
            // A write or send that waited for the response can have started the timer,
            // and then the caller dropped it.
            Timeout::reset_opt(self.end_timeout.as_mut());
        }
    }

    fn poll_wait_handle(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let Some(handle) = self.state.handle() else {
            return Poll::Ready(Ok(()));
        };

        let Poll::Ready(res) = Pin::new(&mut *handle).poll(cx) else {
            ready!(Timeout::poll_opt(
                self.end_timeout.as_mut(),
                &mut self.sleep,
                cx
            ));

            // We can do nothing useful here, so just shut down the background task.
            handle.abort();
            tracing::debug!("insert timed out");
            return Poll::Ready(Err(Error::TimedOut));
        };

        let res = match res {
            Ok(res) => res,
            Err(err) if err.is_panic() => panic::resume_unwind(err.into_panic()),
            Err(err) => Err(Error::Custom(format!("unexpected error: {err}"))),
        };

        // The server can reply with a success before it reads the whole body, for example
        // to `INSERT ... SELECT ... FROM input() LIMIT 1`. If a chunk stayed in the channel,
        // it did not get to the server. If the request body read all chunks that were sent,
        // the success is the result: the client cannot know if hyper or a proxy lost
        // a part of a chunk that the request body read.
        let res = match res {
            Ok(()) if self.state.unread().is_some_and(|unread| !unread.is_empty()) => {
                self.incomplete = true;
                Err(Error::Network("channel closed".into()))
            }
            res => res,
        };

        // Records the byte counts if the request ended before `end()`.
        self.state.terminated(&self.span);
        self.state = InsertState::Completed;

        tracing::trace!("finished insert");

        Poll::Ready(res.inspect_err(|e| e.record_in_current_span("error from insert query")))
    }

    #[cold]
    #[track_caller]
    #[inline(never)]
    fn init_request(&mut self) -> Result<()> {
        debug_assert!(matches!(self.state, InsertState::NotStarted { .. }));
        let (client, sql) = self.state.client_with_sql().unwrap(); // checked above

        let _span = self.span.enter();

        tracing::trace!("beginning insert");

        let mut url = Url::parse(&client.url).map_err(|err| Error::InvalidParams(err.into()))?;
        let mut pairs = url.query_pairs_mut();
        pairs.clear();

        if let Some(database) = &client.database {
            pairs.append_pair(settings::DATABASE, database);
        }

        pairs.append_pair(settings::QUERY, sql);

        if client.compression.is_enabled() {
            pairs.append_pair(settings::DECOMPRESS, "1");
        }

        for (name, value) in &client.settings {
            pairs.append_pair(name, value);
        }

        pairs.extend_pairs(client.roles.iter().map(|role| (settings::ROLE, role)));

        drop(pairs);

        let mut builder = Request::post(url.as_str());
        builder = with_request_headers(
            builder,
            &client.headers,
            &client.app_product_info,
            &client.stack_product_info,
        );
        builder = with_authentication(builder, &client.authentication);

        let (sender, body) = RequestBody::chunked();

        let request = builder.body(body).map_err(|err| {
            let err = Error::InvalidParams(Box::new(err));
            err.record_in_current_span("invalid params in insert request");
            err
        })?;

        let future = client.http.request(request);

        // Ensure the span created internally is captured as a child of the current span.
        let mut response = Response::new(future, None);

        // TODO: introduce `Executor` to allow bookkeeping of spawned tasks.
        let handle = tokio::spawn(async move { response.finish().await });

        self.state = InsertState::Active {
            handle,
            sender,
            sent_bytes: 0,
            encoded_bytes: 0,
        };
        Ok(())
    }

    pub(crate) fn abort(&mut self) {
        let _span = self.span.enter();

        if let InsertState::Active { sender, .. } = &mut self.state {
            sender.abort();
        }

        self.state.terminated(&self.span);
    }
}

impl Drop for InsertFormatted {
    fn drop(&mut self) {
        self.abort();
    }
}

/// A wrapper around [`InsertFormatted`] which buffers writes.
pub struct BufInsertFormatted {
    insert: InsertFormatted,
    buffer: BytesMut,
    /// Nominal capacity, stored separately because [`Self::write_buffered()`] can grow the buffer.
    nominal_capacity: usize,
}

impl BufInsertFormatted {
    fn new(insert: InsertFormatted, capacity: usize) -> Self {
        Self {
            insert,
            buffer: BytesMut::with_capacity(capacity),
            nominal_capacity: capacity,
        }
    }

    /// Return the number of buffered bytes.
    #[inline(always)]
    pub fn buf_len(&self) -> usize {
        self.buffer.len()
    }

    /// Return the current capacity of the buffer.
    ///
    /// Note: Size is Not Constant
    /// This may be smaller than the original capacity if part of the buffer
    /// is still being used by the connection.
    ///
    /// This may be larger if a call to [`Self::write_buffered()`] caused the buffer to expand.
    #[inline(always)]
    pub fn capacity(&self) -> usize {
        self.buffer.capacity()
    }

    /// Return the set capacity of the buffer.
    ///
    /// The current capacity may be larger than this if a call to [`Self::write_buffered()`]
    /// caused the buffer to expand.
    #[inline(always)]
    pub fn nominal_capacity(&self) -> usize {
        self.nominal_capacity
    }

    #[inline(always)]
    pub(crate) fn buffer_mut(&mut self) -> &mut BytesMut {
        &mut self.buffer
    }

    pub(crate) fn expect_client_mut(&mut self) -> &mut Client {
        self.insert.state.expect_client_mut()
    }

    pub(crate) fn set_timeouts(
        &mut self,
        send_timeout: Option<Duration>,
        end_timeout: Option<Duration>,
    ) {
        self.insert.set_timeouts(send_timeout, end_timeout);
    }

    #[doc(hidden)]
    pub fn _priv_span(&self) -> &tracing::Span {
        self.insert.span()
    }

    /// Write data to the buffer without waiting for it to be flushed.
    ///
    /// May cause the buffer to resize to fit the data.
    #[inline(always)]
    pub fn write_buffered(&mut self, data: &[u8]) {
        self.buffer.extend_from_slice(data);
    }

    /// Write some data to the buffer, flushing first if it is already full.
    ///
    /// Returns the number of bytes written, which may be less than `data.len()` if the remaining
    /// capacity was smaller.
    ///
    /// Cancel-safe. Until this returns `Ok(n)`, the contents of `data` are not yet written to the
    /// buffer.
    // `#[inline]` is *supposed* to work on `async fn`
    // https://doc.rust-lang.org/reference/attributes/codegen.html#r-attributes.codegen.inline.async
    // but it's apparently not implemented yet: https://github.com/rust-lang/rust/pull/149245
    #[inline(always)]
    pub async fn write(&mut self, data: &[u8]) -> Result<usize> {
        std::future::poll_fn(|cx| self.poll_write_inner(data, cx)).await
    }

    // `poll_write` but it returns `crate::Result` instead of `io::Result`
    #[inline(always)]
    fn poll_write_inner(&mut self, data: &[u8], cx: &mut Context<'_>) -> Poll<Result<usize>> {
        // We don't want to wait for the buffer to be full before we start the request,
        // in the event of an error.
        self.init_request_if_required()?;

        // After the request ended, the data cannot be sent. Return the error of the request.
        // An empty write has no data, so it does not fail: `end()` returns the result.
        if !data.is_empty() && self.insert.is_closed() {
            return self.insert.poll_closed(cx).map(Err);
        }

        // Capacity calculations change a little bit from those in, e.g., `tokio::io::BufWriter`
        // since we always need to copy into the buffer to send chunks on the connection.
        if self.buffer.len() >= self.nominal_capacity {
            ready!(self.poll_flush_inner(cx))?;
            debug_assert!(self.buffer.is_empty());
        }

        // Eliminates the need for a special check in `write_all()`;
        // we need to copy to *some* buffer anyway because of how this type works.
        if self.nominal_capacity == 0 {
            self.buffer.extend_from_slice(data);
            return Poll::Ready(Ok(data.len()));
        }

        // Guaranteed to be >= 1 by the above checks.
        let remaining_capacity = self.nominal_capacity - self.buffer.len();

        let write_len = cmp::min(remaining_capacity, data.len());

        self.buffer.extend_from_slice(&data[..write_len]);
        Poll::Ready(Ok(write_len))
    }

    /// Flush the buffer to the server as a single chunk.
    ///
    /// If [compression is enabled][Client::with_compression], the full buffer will be compressed.
    #[inline(always)]
    pub async fn flush(&mut self) -> Result<()> {
        std::future::poll_fn(|cx| self.poll_flush_inner(cx)).await
    }

    #[inline(always)]
    fn poll_flush_inner(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        // If data could not be sent, an earlier poll can have taken it from the buffer.
        // Then return the error, also with an empty buffer.
        if self.buffer.is_empty() && !self.insert.incomplete {
            return Poll::Ready(Ok(()));
        }

        ready!(self.insert.poll_ready(cx))?;
        self.poll_send_buffer(cx)
    }

    /// Sends the buffer as one chunk. Call only after `poll_ready()` returned `Ready(Ok(()))`.
    fn poll_send_buffer(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        let data = self.buffer.split().freeze();

        let original_size: u64 = data.len().try_into().unwrap_or(u64::MAX);

        #[cfg(any(feature = "lz4", feature = "zstd"))]
        let data = if self.insert.compression.is_enabled() {
            CompressedData::new(&data, self.insert.compression)?.compressed
        } else {
            data
        };

        let ControlFlow::Break(res) = self.insert.try_send(data, original_size) else {
            unreachable!("BUG: we just checked that `ChunkSender` was ready")
        };

        if res.is_err() {
            // The channel can close after `poll_ready()`, e.g. during the compression above.
            // The data is no longer in the buffer, so the insert is incomplete now,
            // also if the caller drops this future.
            self.insert.incomplete = true;
            return self.insert.poll_closed(cx).map(Err);
        }

        Poll::Ready(res)
    }

    /// Flushes the buffer, then calls [`InsertFormatted::end()`].
    ///
    /// Cancel-safe.
    #[inline(always)]
    pub async fn end(&mut self) -> Result<()> {
        std::future::poll_fn(|cx| self.poll_end(cx)).await
    }

    #[inline(always)]
    fn poll_end(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>> {
        // Before the flush, because the flush can wait for the response.
        self.insert.start_end();

        if !self.buffer.is_empty() {
            ready!(self.poll_flush_inner(cx))?;
            debug_assert!(self.buffer.is_empty());
        }

        self.insert.poll_end(cx)
    }

    /// Returns `Ok(true)` if the request was freshly started, `Err(...)` on error,
    /// or `Ok(false)` otherwise.
    #[inline]
    pub(crate) fn init_request_if_required(&mut self) -> Result<bool> {
        if self.insert.state.is_not_started() {
            self.insert.init_request().map(|_| true)
        } else {
            Ok(false)
        }
    }

    pub(crate) fn abort(&mut self) {
        self.insert.abort();
    }
}

impl AsyncWrite for BufInsertFormatted {
    #[inline(always)]
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::result::Result<usize, io::Error>> {
        self.poll_write_inner(buf, cx).map_err(Into::into)
    }

    #[inline(always)]
    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), io::Error>> {
        self.poll_flush_inner(cx).map_err(Into::into)
    }

    #[inline(always)]
    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::result::Result<(), io::Error>> {
        self.poll_end(cx).map_err(Into::into)
    }
}

impl Timeout {
    fn new_opt(duration: Option<Duration>) -> Option<Self> {
        duration.map(|duration| Self {
            duration,
            is_set: false,
        })
    }

    /// Returns `Poll::Pending` if `None`.
    #[inline(always)]
    fn poll_opt(
        this: Option<&mut Self>,
        sleep: &mut Option<Pin<Box<Sleep>>>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        if let Some(this) = this {
            this.poll(sleep, cx)
        } else {
            Poll::Pending
        }
    }

    #[inline]
    fn poll(&mut self, sleep: &mut Option<Pin<Box<Sleep>>>, cx: &mut Context<'_>) -> Poll<()> {
        // Lazily initialize `sleep()` to avoid paying for the allocation if we're not gonna use it.
        // Also avoids the need for a Tokio runtime if just testing setters,
        // e.g. in `insert_native::tests`.
        let sleep = sleep.get_or_insert_with(|| {
            let sleep = Box::pin(tokio::time::sleep(self.duration));
            self.is_set = true;
            sleep
        });

        if !self.is_set {
            let now = Instant::now();

            let deadline = now
                .checked_add(self.duration)
                // What `tokio::time::sleep()` does if the duration overflows `Instant`
                // https://github.com/tokio-rs/tokio/blob/ea91b33ca57ff0581b38e735cc108f831bccbdaa/tokio/src/time/sleep.rs#L126-L129
                // https://github.com/tokio-rs/tokio/blob/ea91b33ca57ff0581b38e735cc108f831bccbdaa/tokio/src/time/instant.rs#L57-L63
                .unwrap_or_else(|| now + Duration::from_secs(86400 * 365 * 30));

            sleep.as_mut().reset(deadline);
            self.is_set = true;
        }

        ready!(sleep.as_mut().poll(cx));
        self.is_set = false;

        Poll::Ready(())
    }

    #[inline(always)]
    fn reset_opt(this: Option<&mut Self>) {
        if let Some(this) = this {
            this.is_set = false;
        }
    }
}

fn to_u64_saturating(n: usize) -> u64 {
    n.try_into().unwrap_or(u64::MAX)
}

// Just so I don't have to repeat this feature flag a hundred times.
#[cfg(any(feature = "lz4", feature = "zstd"))]
mod compression {
    use crate::Compression;
    use crate::error::{Error, Result};
    use crate::insert_formatted::{InsertFormatted, to_u64_saturating};
    use bytes::Bytes;

    /// A chunk of pre-compressed data.
    #[cfg_attr(docsrs, doc(cfg(any(feature = "lz4", feature = "zstd"))))]
    pub struct CompressedData {
        pub(crate) compressed: Bytes,
        pub(crate) original_size: u64,
    }

    impl CompressedData {
        /// Compress a slice of bytes using the specified compression method.
        ///
        /// # Errors
        /// Returns [`Error::Compression`] if `compression` is [`Compression::None`].
        pub fn new(data: &[u8], compression: Compression) -> Result<Self> {
            let original_size = to_u64_saturating(data.len());

            match compression {
                Compression::None => Err(Error::Compression(
                    "cannot pre-compress data when compression is disabled".into(),
                )),
                #[cfg(feature = "lz4")]
                #[allow(deprecated)]
                Compression::Lz4 | Compression::Lz4Hc(_) => Ok(Self {
                    compressed: crate::compression::lz4::compress(data)?,
                    original_size,
                }),
                #[cfg(feature = "zstd")]
                Compression::Zstd(level) => Ok(Self {
                    compressed: crate::compression::zstd::compress(data, Some(level))?,
                    original_size,
                }),
            }
        }

        /// Compress a slice of bytes using LZ4.
        #[cfg(feature = "lz4")]
        #[deprecated(note = "use `CompressedData::new()` instead")]
        #[inline(always)]
        pub fn from_slice(slice: &[u8]) -> Self {
            Self {
                original_size: to_u64_saturating(slice.len()),
                compressed: crate::compression::lz4::compress(slice)
                    .expect("BUG: `lz4::compress()` should not error"),
            }
        }
    }

    #[cfg(feature = "lz4")]
    impl<T> From<T> for CompressedData
    where
        T: AsRef<[u8]>,
    {
        #[inline(always)]
        #[allow(deprecated)]
        fn from(value: T) -> Self {
            Self::from_slice(value.as_ref())
        }
    }

    impl InsertFormatted {
        /// Send a chunk of pre-compressed data.
        ///
        /// # Errors
        /// In addition to network errors, this will return [`Error::Compression`] if the
        /// [`Client`][crate::Client] does not have compression enabled.
        pub async fn send_compressed(&mut self, data: CompressedData) -> Result<()> {
            if !self.compression.is_enabled() {
                return Err(Error::Compression(
                    "attempting to send compressed data, but compression is not enabled".into(),
                ));
            }

            self.send_inner(data.compressed, data.original_size).await
        }
    }
}

#[cfg(test)]
mod tests {
    // These tests do not use a ClickHouse server: they must end the request at a known point,
    // before a given call. With a server, the client sees the reply at a time that a test cannot
    // control. ClickHouse can end a successful insert early too (`input()` with `LIMIT`).
    use super::*;
    use http_body_util::BodyExt;
    use tokio::sync::oneshot;

    /// Returns a started insert with its request body. The request ends with the response
    /// that is sent with `respond`. Read chunks from the body as the server does, and drop
    /// the body to end the request before the end of the data, as a server can do with
    /// an early response.
    fn started_insert() -> (InsertFormatted, RequestBody, oneshot::Sender<Result<()>>) {
        let client = Client::default();
        let mut insert = InsertFormatted::new(&client, "INSERT INTO t FORMAT CSV".into(), None);

        let (sender, body) = RequestBody::chunked();
        let (respond, response) = oneshot::channel::<Result<()>>();
        let handle = tokio::spawn(async move { response.await.unwrap_or(Ok(())) });

        insert.state = InsertState::Active {
            sender,
            handle,
            sent_bytes: 0,
            encoded_bytes: 0,
        };

        (insert, body, respond)
    }

    /// Reads one chunk from the request body, as the server does.
    async fn read_chunk(body: &mut RequestBody) {
        let frame = body.frame().await.unwrap().unwrap();
        assert!(frame.is_data());
    }

    fn server_error() -> Result<()> {
        Err(Error::BadResponse("Code: 60. missing table".into()))
    }

    fn assert_channel_closed<T: std::fmt::Debug>(res: Result<T>) {
        assert!(
            matches!(&res, Err(Error::Network(err)) if err.to_string() == "channel closed"),
            "expected the network error, got {res:?}"
        );
    }

    fn assert_server_error<T: std::fmt::Debug>(res: Result<T>) {
        assert!(
            matches!(&res, Err(Error::BadResponse(msg)) if msg.starts_with("Code: 60.")),
            "expected the server error, got {res:?}"
        );
    }

    // The request ends with a successful response before it reads the last chunk.
    // `end()` must not return the response as success.
    #[tokio::test]
    async fn buffered_end_fails_if_request_ended_before_end() {
        let (insert, body, respond) = started_insert();
        let mut insert = insert.buffered_with_capacity(1024);

        insert.write_buffered(b"1\n");
        insert.flush().await.unwrap();
        drop(body);

        let mut end = std::pin::pin!(insert.end());
        // The first poll waits for the response.
        let poll = std::future::poll_fn(|cx| Poll::Ready(end.as_mut().poll(cx))).await;
        assert!(poll.is_pending(), "{poll:?}");

        respond.send(Ok(())).unwrap();
        assert_channel_closed(end.await);
    }

    #[tokio::test]
    async fn end_fails_if_request_ended_before_end() {
        let (mut insert, body, respond) = started_insert();

        insert.send(Bytes::from_static(b"1\n")).await.unwrap();
        drop(body);
        respond.send(Ok(())).unwrap();

        assert_channel_closed(insert.end().await);
    }

    // `send()` must not return the response as success if the chunk was not sent.
    #[tokio::test]
    async fn send_fails_if_request_ended() {
        let (mut insert, body, respond) = started_insert();

        drop(body);
        respond.send(Ok(())).unwrap();

        assert_channel_closed(insert.send(Bytes::from_static(b"1\n")).await);
    }

    // The server read every chunk, committed the insert and ended the request before `end()`.
    // `end()` must return the success: an error makes a retry insert the data twice.
    #[tokio::test]
    async fn end_succeeds_if_server_read_all_chunks() {
        let (mut insert, mut body, respond) = started_insert();

        insert.send(Bytes::from_static(b"1\n")).await.unwrap();
        read_chunk(&mut body).await;
        drop(body);
        respond.send(Ok(())).unwrap();

        insert.end().await.unwrap();
    }

    #[tokio::test]
    async fn buffered_end_succeeds_if_server_read_all_chunks() {
        let (insert, mut body, respond) = started_insert();
        let mut insert = insert.buffered_with_capacity(1024);

        insert.write_buffered(b"1\n");
        insert.flush().await.unwrap();
        read_chunk(&mut body).await;
        drop(body);
        respond.send(Ok(())).unwrap();

        // A flush with an empty buffer sends nothing, so it does not fail.
        insert.flush().await.unwrap();
        insert.end().await.unwrap();
    }

    // After an early reply, a buffered flush returns the server error (#616).
    #[tokio::test]
    async fn buffered_flush_returns_server_error() {
        let (insert, mut body, respond) = started_insert();
        let mut insert = insert.buffered_with_capacity(1024);

        insert.write_buffered(b"1\n");
        insert.flush().await.unwrap();
        read_chunk(&mut body).await;
        drop(body);
        respond.send(server_error()).unwrap();

        insert.write_buffered(b"2\n");
        assert_server_error(insert.flush().await);
    }

    // The unbuffered path returned the server error before the fix of #616 too.
    #[tokio::test]
    async fn send_returns_server_error() {
        let (mut insert, body, respond) = started_insert();

        drop(body);
        respond.send(server_error()).unwrap();

        assert_server_error(insert.send(Bytes::from_static(b"1\n")).await);
    }

    // A write that returned the server error leaves the insert failed:
    // `end()` must not return `Ok(())` after it, also with an empty buffer.
    #[tokio::test]
    async fn buffered_end_fails_after_write_returned_server_error() {
        let (mut insert, mut body, respond) = started_insert();

        insert.send(Bytes::from_static(b"1\n")).await.unwrap();
        read_chunk(&mut body).await;
        drop(body);
        respond.send(server_error()).unwrap();

        let mut insert = insert.buffered_with_capacity(1024);
        assert_server_error(insert.write(b"2\n").await);
        assert_channel_closed(insert.write(b"2\n").await);
        assert_channel_closed(insert.end().await);
    }

    // An empty write or send has no data that can get lost. After the server committed
    // the insert, it must not make `end()` fail: an error makes a retry insert the data twice.
    #[tokio::test]
    async fn buffered_empty_write_after_commit_succeeds() {
        let (mut insert, mut body, respond) = started_insert();

        insert.send(Bytes::from_static(b"1\n")).await.unwrap();
        read_chunk(&mut body).await;
        drop(body);
        respond.send(Ok(())).unwrap();

        let mut insert = insert.buffered_with_capacity(1024);
        assert_eq!(insert.write(&[]).await.unwrap(), 0);
        insert.end().await.unwrap();
    }

    #[tokio::test]
    async fn empty_send_after_commit_succeeds() {
        let (mut insert, mut body, respond) = started_insert();

        insert.send(Bytes::from_static(b"1\n")).await.unwrap();
        read_chunk(&mut body).await;
        drop(body);
        respond.send(Ok(())).unwrap();

        insert.send(Bytes::new()).await.unwrap();
        insert.end().await.unwrap();
    }

    // After the server rejected the insert, an empty send returns the server error,
    // as on `main`. Then `end()` fails too.
    #[tokio::test]
    async fn empty_send_returns_server_error() {
        let (mut insert, mut body, respond) = started_insert();

        insert.send(Bytes::from_static(b"1\n")).await.unwrap();
        read_chunk(&mut body).await;
        drop(body);
        respond.send(server_error()).unwrap();

        assert_server_error(insert.send(Bytes::new()).await);
        assert_channel_closed(insert.send(Bytes::new()).await);
        assert_channel_closed(insert.end().await);
    }

    // The request ends before the request body reads the empty chunk.
    #[tokio::test]
    async fn empty_send_before_commit_succeeds() {
        let (mut insert, mut body, respond) = started_insert();

        insert.send(Bytes::from_static(b"1\n")).await.unwrap();
        read_chunk(&mut body).await;
        insert.send(Bytes::new()).await.unwrap();
        drop(body);
        respond.send(Ok(())).unwrap();

        insert.end().await.unwrap();
    }

    // `write()` is cancel-safe: if the caller drops it before it returns, the data is not
    // written. Then `end()` returns the result of the insert.
    #[tokio::test]
    async fn buffered_end_succeeds_after_cancelled_write() {
        let (mut insert, mut body, respond) = started_insert();

        insert.send(Bytes::from_static(b"1\n")).await.unwrap();
        read_chunk(&mut body).await;
        drop(body);

        let mut insert = insert.buffered_with_capacity(1024);
        {
            let mut write = std::pin::pin!(insert.write(b"2\n"));
            // The write waits for the response.
            let poll = std::future::poll_fn(|cx| Poll::Ready(write.as_mut().poll(cx))).await;
            assert!(poll.is_pending(), "{poll:?}");
        }
        assert_eq!(insert.buf_len(), 0);

        respond.send(Ok(())).unwrap();
        insert.end().await.unwrap();
    }

    #[tokio::test]
    async fn end_succeeds_after_cancelled_send() {
        let (mut insert, mut body, respond) = started_insert();

        insert.send(Bytes::from_static(b"1\n")).await.unwrap();
        read_chunk(&mut body).await;
        drop(body);

        {
            let mut send = std::pin::pin!(insert.send(Bytes::from_static(b"2\n")));
            // The send waits for the response.
            let poll = std::future::poll_fn(|cx| Poll::Ready(send.as_mut().poll(cx))).await;
            assert!(poll.is_pending(), "{poll:?}");
        }

        respond.send(Ok(())).unwrap();
        insert.end().await.unwrap();
    }

    // A cancelled flush keeps the data in the buffer. The data cannot be sent,
    // so `end()` fails.
    #[tokio::test]
    async fn buffered_end_fails_after_cancelled_flush() {
        let (insert, mut body, respond) = started_insert();
        let mut insert = insert.buffered_with_capacity(1024);

        insert.write_buffered(b"1\n");
        insert.flush().await.unwrap();
        read_chunk(&mut body).await;
        drop(body);

        insert.write_buffered(b"2\n");
        {
            let mut flush = std::pin::pin!(insert.flush());
            // The flush waits for the response.
            let poll = std::future::poll_fn(|cx| Poll::Ready(flush.as_mut().poll(cx))).await;
            assert!(poll.is_pending(), "{poll:?}");
        }
        assert_eq!(insert.buf_len(), 2);

        respond.send(Ok(())).unwrap();
        assert_channel_closed(insert.end().await);
    }

    // The channel closes after `poll_ready()` and before the send, e.g. while the flush
    // compresses the buffer. The data has left the buffer, so `end()` fails, also if the caller
    // dropped the flush and the server replied with a success.
    #[tokio::test]
    async fn buffered_end_fails_if_channel_closes_before_send() {
        let (insert, mut body, respond) = started_insert();
        let mut insert = insert.buffered_with_capacity(1024);

        insert.write_buffered(b"1\n");
        insert.flush().await.unwrap();
        read_chunk(&mut body).await;

        insert.write_buffered(b"2\n");
        std::future::poll_fn(|cx| insert.insert.poll_ready(cx))
            .await
            .unwrap();
        drop(body);
        // The send fails, and the flush waits for the response.
        let poll = std::future::poll_fn(|cx| Poll::Ready(insert.poll_send_buffer(cx))).await;
        assert!(poll.is_pending(), "{poll:?}");
        assert_eq!(insert.buf_len(), 0);

        respond.send(Ok(())).unwrap();
        assert_channel_closed(insert.end().await);
    }

    /// Returns a buffered insert with an `end_timeout` of 10 s, after a write that waited for
    /// the response and that the caller dropped. The write started the timer 20 s before.
    async fn insert_after_cancelled_write() -> (BufInsertFormatted, oneshot::Sender<Result<()>>) {
        let (insert, mut body, respond) = started_insert();
        let mut insert = insert
            .with_timeouts(None, Some(Duration::from_secs(10)))
            .buffered_with_capacity(1024);

        insert.write_buffered(b"1\n");
        insert.flush().await.unwrap();
        read_chunk(&mut body).await;
        drop(body);

        {
            let mut write = std::pin::pin!(insert.write(b"2\n"));
            // The write waits for the response.
            let poll = std::future::poll_fn(|cx| Poll::Ready(write.as_mut().poll(cx))).await;
            assert!(poll.is_pending(), "{poll:?}");
        }
        tokio::time::advance(Duration::from_secs(20)).await;

        (insert, respond)
    }

    // `end()` starts the timer of `end_timeout` again, so it waits for the response.
    #[tokio::test(start_paused = true)]
    async fn end_timeout_starts_with_end_after_cancelled_write() {
        let (mut insert, respond) = insert_after_cancelled_write().await;

        let mut end = std::pin::pin!(insert.end());
        let poll = std::future::poll_fn(|cx| Poll::Ready(end.as_mut().poll(cx))).await;
        assert!(poll.is_pending(), "{poll:?}");

        respond.send(Ok(())).unwrap();
        end.await.unwrap();
    }

    // The same before the flush in `end()`, because the flush also waits for the response.
    #[tokio::test(start_paused = true)]
    async fn end_timeout_starts_before_flush_after_cancelled_write() {
        let (mut insert, respond) = insert_after_cancelled_write().await;
        insert.write_buffered(b"3\n");

        let mut end = std::pin::pin!(insert.end());
        let poll = std::future::poll_fn(|cx| Poll::Ready(end.as_mut().poll(cx))).await;
        assert!(poll.is_pending(), "{poll:?}");

        respond.send(Ok(())).unwrap();
        // The data of the flush could not be sent.
        assert_channel_closed(end.await);
    }
}
