use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::{SinkExt, Stream};
use hyper::body::{Body, Frame, SizeHint};
use std::ops::ControlFlow;
use std::{
    error::Error as StdError,
    mem,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
};
// === RequestBody ===

pub struct RequestBody(Inner);

enum Inner {
    Full(Bytes),
    Chunked {
        rx: mpsc::Receiver<Message>,
        unread: UnreadChunks,
    },
}

enum Message {
    Chunk(Bytes),
    Abort,
}

impl RequestBody {
    pub(crate) fn full(content: impl Into<Bytes>) -> Self {
        Self(Inner::Full(content.into()))
    }

    pub(crate) fn chunked() -> (ChunkSender, Self) {
        let (tx, rx) = mpsc::channel(0); // each sender gets a guaranteed slot
        let unread = UnreadChunks::default();
        let sender = ChunkSender {
            tx,
            unread: unread.clone(),
        };
        (sender, Self(Inner::Chunked { rx, unread }))
    }
}

impl Body for RequestBody {
    type Data = Bytes;
    type Error = Box<dyn StdError + Send + Sync>;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match &mut self.get_mut().0 {
            Inner::Full(bytes) if bytes.is_empty() => Poll::Ready(None),
            Inner::Full(bytes) => Poll::Ready(Some(Ok(Frame::data(mem::take(bytes))))),
            Inner::Chunked { rx, unread } => match Pin::new(rx).poll_next(cx) {
                Poll::Ready(Some(Message::Chunk(bytes))) => {
                    unread.remove();
                    Poll::Ready(Some(Ok(Frame::data(bytes))))
                }
                Poll::Ready(Some(Message::Abort)) => Poll::Ready(Some(Err("aborted".into()))),
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.0 {
            Inner::Full(bytes) => bytes.is_empty(),
            Inner::Chunked { .. } => false, // default `Body::is_end_stream()`
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.0 {
            Inner::Full(bytes) => SizeHint::with_exact(bytes.len() as u64),
            Inner::Chunked { .. } => SizeHint::default(), // default `Body::size_hint()`
        }
    }
}

// === UnreadChunks ===

/// The number of chunks that are in the channel and that the request body did not read.
///
/// If the request ends before the request body reads a chunk, the chunk does not get to the server.
#[derive(Clone, Default)]
pub(crate) struct UnreadChunks(Arc<AtomicUsize>);

impl UnreadChunks {
    #[inline(always)]
    fn add(&self) {
        self.0.fetch_add(1, Ordering::AcqRel);
    }

    #[inline(always)]
    fn remove(&self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }

    /// Returns `true` if the request body read all chunks that were sent.
    #[inline(always)]
    pub(crate) fn is_empty(&self) -> bool {
        self.0.load(Ordering::Acquire) == 0
    }
}

// === ChunkSender ===

pub(crate) struct ChunkSender {
    tx: mpsc::Sender<Message>,
    unread: UnreadChunks,
}

impl ChunkSender {
    #[allow(dead_code)] // YAGNI?
    pub(crate) async fn send(&mut self, chunk: Bytes) -> bool {
        // Count the chunk before the request body can read it.
        self.unread.add();
        let sent = self.tx.send(Message::Chunk(chunk)).await.is_ok();
        if !sent {
            self.unread.remove();
        }
        sent
    }

    /// Returns `true` if the receiver has been dropped, e.g. because the request has ended.
    #[inline(always)]
    pub(crate) fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }

    #[inline(always)]
    pub(crate) fn unread(&self) -> &UnreadChunks {
        &self.unread
    }

    #[inline(always)]
    pub(crate) fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        self.tx.poll_ready(cx).map(|res| res.is_ok())
    }

    #[inline(always)]
    pub(crate) fn try_send(
        &mut self,
        chunk: Bytes,
    ) -> ControlFlow<Result<(), &'static str>, Bytes> {
        // Count the chunk before the request body can read it.
        self.unread.add();
        self.tx.try_send(Message::Chunk(chunk)).map_or_else(
            |e| {
                self.unread.remove();

                if e.is_full() {
                    let Message::Chunk(bytes) = e.into_inner() else {
                        unreachable!()
                    };

                    ControlFlow::Continue(bytes)
                } else {
                    ControlFlow::Break(Err("channel closed"))
                }
            },
            |()| ControlFlow::Break(Ok(())),
        )
    }

    pub(crate) fn abort(&self) {
        // `clone()` allows to send even if the channel is full.
        let _ = self.tx.clone().try_send(Message::Abort);
    }
}
