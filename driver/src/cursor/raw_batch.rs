//! Raw batch cursor API for zero-copy document processing.
//!
//! This module provides a high-performance alternative to the standard cursor API when you need
//! direct access to server response batches without per-document deserialization overhead.
//!
//! # When to Use
//!
//! **Use `RawBatchCursor` when:**
//! - Processing high-volume queries where deserialization is a bottleneck
//! - Implementing custom batch-level logic (e.g., batch transformation, filtering)
//! - Inspecting raw BSON structure without a known schema
//! - Forwarding documents without modification (e.g., proxying, caching)
//!
//! **Use regular `Cursor` when:**
//! - Working with strongly-typed `Deserialize` documents
//! - Iterating one document at a time
//! - Deserialization overhead is acceptable for your use case
//!
//! # Example
//!
//! ```no_run
//! # use mongodb::{Client, bson::{doc, Document}};
//! # async fn example() -> mongodb::error::Result<()> {
//! # let client = Client::with_uri_str("mongodb://localhost:27017").await?;
//! # let db = client.database("db");
//! # let coll = db.collection::<Document>("coll");
//! use futures::stream::StreamExt;
//!
//! let mut cursor = coll.find(doc! {}).batch().await?;
//! while let Some(batch) = cursor.next().await {
//!     let batch = batch?;
//!     // Zero-copy access to documents in this batch
//!     for doc_result in batch.doc_slices()? {
//!         let doc = doc_result?;
//!         // Process raw document
//!     }
//! }
//! # Ok(())
//! # }
//! ```

use std::{
    pin::Pin,
    task::{ready, Context, Poll},
};

use futures_core::{future::BoxFuture, Future, Stream};
#[cfg(test)]
use tokio::sync::oneshot;

use crate::{
    bson::{RawArray, RawDocument, RawDocumentBuf},
    change_stream::event::ResumeToken,
    client::{executor::ExecutionContext, options::ServerAddress, AsyncDropToken},
    cmap::conn::PinnedConnectionHandle,
    cursor::common::{kill_cursor, CursorSpecification, PinnedConnection},
    error::{Error, ErrorKind, Result},
    operation::GetMore,
    Client,
    ClientSession,
};

use super::common::CursorInformation;

const CURSOR: &str = "cursor";
const FIRST_BATCH: &str = "firstBatch";
const NEXT_BATCH: &str = "nextBatch";

/// A raw batch response returned by the server for a cursor getMore/find.
///
/// This provides zero-copy access to the server's batch array via
/// [`doc_slices`](RawBatch::doc_slices).
#[derive(Clone, Debug)]
pub struct RawBatch {
    reply: RawDocumentBuf,
}

impl RawBatch {
    pub(crate) fn new(reply: RawDocumentBuf) -> Self {
        Self { reply }
    }

    /// Returns a borrowed view of the batch array (`firstBatch` or `nextBatch`) without copying.
    ///
    /// This lets callers iterate over [`crate::bson::RawDocument`] items directly for maximal
    /// performance.
    pub fn doc_slices(&self) -> Result<&RawArray> {
        let root = self.reply.as_ref();
        let cursor = root
            .get_document(CURSOR)
            .map_err(|_| Error::invalid_response("missing cursor subdocument"))?;

        let docs = cursor
            .get(FIRST_BATCH)?
            .or_else(|| cursor.get(NEXT_BATCH).ok().flatten())
            .ok_or_else(|| {
                Error::invalid_response(format!("missing {FIRST_BATCH}/{NEXT_BATCH}"))
            })?;

        docs.as_array()
            .ok_or_else(|| Error::invalid_response(format!("invalid {FIRST_BATCH}/{NEXT_BATCH}")))
    }

    /// Returns a reference to the full server response document.
    ///
    /// This provides access to all fields in the server's response, including cursor metadata,
    /// for debugging or custom parsing.
    pub fn as_raw_document(&self) -> &RawDocument {
        self.reply.as_ref()
    }
}

/// Streams the results of a query, providing direct access to each batch of results.
pub struct RawBatchCursor {
    client: Client,
    drop_token: AsyncDropToken,
    state: CursorState,
    provider: GetMoreRawProvider<'static, ImplicitClientSessionHandle>,
    drop_address: Option<ServerAddress>,
    #[cfg(feature = "opentelemetry")]
    disable_drop_op_span: bool,
    #[cfg(test)]
    kill_watcher: Option<oneshot::Sender<()>>,
}

#[allow(dead_code, unreachable_code, clippy::diverging_sub_expression)]
const _: fn() = || {
    fn assert_unpin<T: Unpin>(_t: T) {}

    let _rb: RawBatchCursor = todo!();
    assert_unpin(_rb);
};

/// The state of a server-side cursor, shared by [`RawBatchCursor`] and [`SessionRawBatchCursor`].
#[derive(Debug)]
struct CursorState {
    info: CursorInformation,
    exhausted: bool,
    pinned_connection: PinnedConnection,
    post_batch_resume_token: Option<ResumeToken>,
    buffered_reply: Option<BufferedReply>,
    #[cfg(feature = "opentelemetry")]
    span: Option<crate::otel::OpSpan>,
}

impl CursorState {
    fn new(spec: CursorSpecification, pin: Option<PinnedConnectionHandle>) -> Self {
        Self {
            exhausted: spec.info.id == 0,
            info: spec.info,
            pinned_connection: PinnedConnection::new(pin),
            post_batch_resume_token: spec.post_batch_resume_token,
            buffered_reply: Some(BufferedReply::new(spec.initial_reply)),
            #[cfg(feature = "opentelemetry")]
            span: None,
        }
    }

    fn mark_exhausted(&mut self) {
        self.exhausted = true;
        self.pinned_connection = PinnedConnection::Unpinned;
    }

    fn has_next(&self) -> bool {
        !self.exhausted
            || self
                .buffered_reply
                .as_ref()
                .is_some_and(|buffered| buffered.has_docs)
    }

    fn poll_next_batch<'s, S: ClientSessionHandle<'s>>(
        &mut self,
        provider: &mut GetMoreRawProvider<'s, S>,
        client: &Client,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RawBatch>>> {
        loop {
            // If a getMore is in flight, poll it and update state.
            if let Some(future) = provider.executing_future() {
                let get_more_out = ready!(Pin::new(future).poll(cx));
                let error = match get_more_out.result {
                    Ok(out) => {
                        self.buffered_reply = Some(BufferedReply::new(out.raw_reply));
                        self.post_batch_resume_token = out.post_batch_resume_token;
                        if out.exhausted {
                            self.mark_exhausted();
                        }
                        if out.id != 0 {
                            self.info.id = out.id;
                        }
                        self.info.ns = out.ns;
                        None
                    }
                    Err(e) => {
                        if matches!(*e.kind, ErrorKind::Command(ref ce) if ce.code == 43 || ce.code == 237)
                        {
                            self.mark_exhausted();
                        }
                        if e.is_network_error() {
                            // Flag the connection as invalid, preventing a killCursors
                            // command, but leave the connection pinned.
                            self.pinned_connection.invalidate();
                        }
                        Some(e)
                    }
                };
                provider.clear_execution(get_more_out.session, self.exhausted);
                if let Some(e) = error {
                    return Poll::Ready(Some(Err(e)));
                }
            }

            // Yield any buffered reply.
            if let Some(buffered) = self.buffered_reply.take() {
                return Poll::Ready(Some(Ok(RawBatch::new(buffered.reply))));
            }

            // If not exhausted and the connection is valid, start a getMore and iterate.
            if !self.exhausted && !self.pinned_connection.is_invalid() {
                provider.start_execution(
                    self.info.clone(),
                    client.clone(),
                    self.pinned_connection.handle(),
                    #[cfg(feature = "opentelemetry")]
                    self.span.clone(),
                );
                continue;
            }

            // Otherwise, we're done.
            return Poll::Ready(None);
        }
    }
}

/// A server reply along with cached "has documents" status.
#[derive(Debug)]
struct BufferedReply {
    reply: RawDocumentBuf,
    has_docs: bool,
}

impl BufferedReply {
    fn new(reply: RawDocumentBuf) -> Self {
        let has_docs = reply
            .get_document(CURSOR)
            .ok()
            .and_then(|cursor| {
                cursor
                    .get_array(FIRST_BATCH)
                    .or_else(|_| cursor.get_array(NEXT_BATCH))
                    .ok()
            })
            .is_some_and(|batch| !batch.is_empty());
        Self { reply, has_docs }
    }
}

impl crate::cursor::NewCursor for RawBatchCursor {
    fn generic_new(
        client: Client,
        spec: CursorSpecification,
        implicit_session: Option<ClientSession>,
        pinned: Option<PinnedConnectionHandle>,
    ) -> Result<Self> {
        Ok(Self::new(client, spec, implicit_session, pinned))
    }
}

impl RawBatchCursor {
    fn new(
        client: Client,
        spec: CursorSpecification,
        session: Option<ClientSession>,
        pin: Option<PinnedConnectionHandle>,
    ) -> Self {
        let exhausted = spec.info.id == 0;
        Self {
            client: client.clone(),
            drop_token: client.register_async_drop(),
            drop_address: None,
            #[cfg(feature = "opentelemetry")]
            disable_drop_op_span: false,
            #[cfg(test)]
            kill_watcher: None,
            state: CursorState::new(spec, pin),
            provider: if exhausted {
                GetMoreRawProvider::Done
            } else {
                GetMoreRawProvider::Idle(Box::new(ImplicitClientSessionHandle(session)))
            },
        }
    }

    pub(crate) fn is_exhausted(&self) -> bool {
        self.state.exhausted
    }

    pub(crate) fn has_next(&self) -> bool {
        self.state.has_next()
    }

    pub(crate) fn post_batch_resume_token(&self) -> Option<&ResumeToken> {
        self.state.post_batch_resume_token.as_ref()
    }

    pub(crate) fn address(&self) -> &ServerAddress {
        &self.state.info.address
    }

    pub(crate) fn set_drop_address(&mut self, address: ServerAddress) {
        self.drop_address = Some(address);
    }

    #[cfg(feature = "opentelemetry")]
    pub(crate) fn disable_drop_op_span(&mut self) {
        self.disable_drop_op_span = true;
    }

    pub(crate) fn client(&self) -> &Client {
        &self.client
    }

    #[cfg(test)]
    pub(crate) fn set_kill_watcher(&mut self, tx: oneshot::Sender<()>) {
        assert!(
            self.kill_watcher.is_none(),
            "cursor already has a kill_watcher"
        );
        self.kill_watcher = Some(tx);
    }

    /// Extracts the stored implicit [`ClientSession`], if any.
    pub(crate) fn take_implicit_session(&mut self) -> Option<ClientSession> {
        self.provider.take_implicit_session()
    }

    #[cfg(feature = "opentelemetry")]
    pub(crate) fn set_span(&mut self, span: Option<crate::otel::OpSpan>) {
        self.state.span = span;
    }

    #[cfg(all(test, feature = "opentelemetry"))]
    pub(crate) fn id(&self) -> i64 {
        self.state.info.id
    }
}

impl Stream for RawBatchCursor {
    type Item = Result<RawBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.state
            .poll_next_batch(&mut this.provider, &this.client, cx)
    }
}

impl Drop for RawBatchCursor {
    fn drop(&mut self) {
        if self.is_exhausted() || self.state.pinned_connection.is_invalid() {
            return;
        }
        let drop_address = self
            .drop_address
            .take()
            .unwrap_or_else(|| self.state.info.address.clone());
        self.drop_token.spawn(kill_cursor(
            self.client.collection(&self.state.info.ns),
            self.state.info.id,
            self.state.pinned_connection.handle().map(|h| h.replicate()),
            drop_address,
            #[cfg(feature = "opentelemetry")]
            self.disable_drop_op_span
                .then(crate::otel::OpSpan::disabled),
            #[cfg(test)]
            self.kill_watcher.take(),
        ));
    }
}

/// A raw batch cursor that was created with a [`ClientSession`] and must be iterated using one.
#[derive(Debug)]
pub struct SessionRawBatchCursor {
    client: Client,
    drop_token: AsyncDropToken,
    state: CursorState,
    drop_address: Option<ServerAddress>,
    #[cfg(feature = "opentelemetry")]
    disable_drop_op_span: bool,
    #[cfg(test)]
    kill_watcher: Option<oneshot::Sender<()>>,
}

impl super::NewCursor for SessionRawBatchCursor {
    fn generic_new(
        client: Client,
        spec: CursorSpecification,
        _implicit_session: Option<ClientSession>,
        pinned: Option<PinnedConnectionHandle>,
    ) -> Result<Self> {
        Ok(Self::new(client, spec, pinned))
    }
}

impl SessionRawBatchCursor {
    fn new(
        client: Client,
        spec: CursorSpecification,
        pinned: Option<PinnedConnectionHandle>,
    ) -> Self {
        Self {
            drop_token: client.register_async_drop(),
            client,
            state: CursorState::new(spec, pinned),
            drop_address: None,
            #[cfg(feature = "opentelemetry")]
            disable_drop_op_span: false,
            #[cfg(test)]
            kill_watcher: None,
        }
    }

    /// Retrieves a [`SessionRawBatchCursorStream`] to iterate this cursor. The session provided
    /// must be the same session used to create the cursor.
    pub fn stream<'session>(
        &mut self,
        session: &'session mut ClientSession,
    ) -> SessionRawBatchCursorStream<'_, 'session> {
        SessionRawBatchCursorStream {
            parent: self,
            provider: GetMoreRawProvider::Idle(Box::new(ExplicitClientSessionHandle(session))),
        }
    }

    pub(crate) fn address(&self) -> &ServerAddress {
        &self.state.info.address
    }

    pub(crate) fn set_drop_address(&mut self, address: ServerAddress) {
        self.drop_address = Some(address);
    }

    #[cfg(feature = "opentelemetry")]
    pub(crate) fn disable_drop_op_span(&mut self) {
        self.disable_drop_op_span = true;
    }

    pub(crate) fn is_exhausted(&self) -> bool {
        self.state.exhausted
    }

    pub(crate) fn post_batch_resume_token(&self) -> Option<&ResumeToken> {
        self.state.post_batch_resume_token.as_ref()
    }

    #[cfg(test)]
    pub(crate) fn set_kill_watcher(&mut self, tx: oneshot::Sender<()>) {
        assert!(
            self.kill_watcher.is_none(),
            "cursor already has a kill_watcher"
        );
        self.kill_watcher = Some(tx);
    }

    pub(crate) fn client(&self) -> &Client {
        &self.client
    }

    #[cfg(feature = "opentelemetry")]
    pub(crate) fn set_span(&mut self, span: Option<crate::otel::OpSpan>) {
        self.state.span = span;
    }
}

impl Drop for SessionRawBatchCursor {
    fn drop(&mut self) {
        if self.is_exhausted() || self.state.pinned_connection.is_invalid() {
            return;
        }
        let drop_address = self
            .drop_address
            .take()
            .unwrap_or_else(|| self.state.info.address.clone());
        self.drop_token.spawn(kill_cursor(
            self.client.collection(&self.state.info.ns),
            self.state.info.id,
            self.state.pinned_connection.handle().map(|h| h.replicate()),
            drop_address,
            #[cfg(feature = "opentelemetry")]
            self.disable_drop_op_span
                .then(crate::otel::OpSpan::disabled),
            #[cfg(test)]
            self.kill_watcher.take(),
        ));
    }
}

/// A [`Stream`] type for the results of [`SessionRawBatchCursor`].  Returned from
/// [`SessionRawBatchCursor::stream`].
pub struct SessionRawBatchCursorStream<'cursor, 'session> {
    parent: &'cursor mut SessionRawBatchCursor,
    provider: GetMoreRawProvider<'session, ExplicitClientSessionHandle<'session>>,
}

impl Stream for SessionRawBatchCursorStream<'_, '_> {
    type Item = Result<RawBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.parent
            .state
            .poll_next_batch(&mut this.provider, &this.parent.client, cx)
    }
}

#[derive(Debug)]
struct GetMoreRawResultAndSession<S> {
    result: Result<crate::results::GetMoreResult>,
    session: S,
}

enum GetMoreRawProvider<'s, S> {
    Executing(BoxFuture<'s, GetMoreRawResultAndSession<S>>),
    Idle(Box<S>),
    Done,
}

impl GetMoreRawProvider<'static, ImplicitClientSessionHandle> {
    /// Extracts the stored implicit [`ClientSession`], if any.
    /// The provider cannot be started again after this call.
    fn take_implicit_session(&mut self) -> Option<ClientSession> {
        match self {
            Self::Idle(session) => session.take_implicit_session(),
            Self::Executing(..) | Self::Done => None,
        }
    }
}

impl<'s, S: ClientSessionHandle<'s>> GetMoreRawProvider<'s, S> {
    fn executing_future(&mut self) -> Option<&mut BoxFuture<'s, GetMoreRawResultAndSession<S>>> {
        if let Self::Executing(future) = self {
            Some(future)
        } else {
            None
        }
    }

    fn clear_execution(&mut self, session: S, exhausted: bool) {
        if exhausted && session.is_implicit() {
            *self = Self::Done
        } else {
            *self = Self::Idle(Box::new(session))
        }
    }

    fn start_execution(
        &mut self,
        info: CursorInformation,
        client: Client,
        pinned_connection: Option<&PinnedConnectionHandle>,
        #[cfg(feature = "opentelemetry")] span: Option<crate::otel::OpSpan>,
    ) {
        take_mut::take(self, |this| {
            if let Self::Idle(mut session) = this {
                let pinned = pinned_connection.map(|c| c.replicate());
                let fut = Box::pin(async move {
                    let mut get_more = GetMore::new(info, pinned.as_ref());
                    let mut context = ExecutionContext::explicit(session.borrow_mut());
                    #[cfg(feature = "opentelemetry")]
                    {
                        context.span = span;
                    }
                    let res = client
                        .execute_operation_with_details(&mut get_more, &mut context)
                        .await;
                    GetMoreRawResultAndSession {
                        result: res.map(|d| d.output),
                        session: *session,
                    }
                });
                Self::Executing(fut)
            } else {
                this
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        net::SocketAddr,
        sync::{
            atomic::{AtomicI64, AtomicUsize, Ordering},
            Arc,
        },
        time::Duration,
    };

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        sync::mpsc,
    };

    use super::*;
    use crate::{
        bson::{doc, oid::ObjectId, Document},
        options::{ClientOptions, ReadPreference, SelectionCriteria},
    };

    #[test]
    fn raw_batch_into_docs_works() {
        let reply_doc: Document = doc! {
            "ok": 1,
            "cursor": {
                "id": 0_i64,
                "ns": "db.coll",
                "firstBatch": [
                    { "x": 1 },
                    { "x": 2 }
                ]
            }
        };
        let raw = crate::bson_compat::serialize_to_raw_document_buf(&reply_doc).unwrap();

        let batch = RawBatch::new(raw);
        let docs: Vec<_> = batch.doc_slices().unwrap().into_iter().collect();
        assert_eq!(docs.len(), 2);
    }

    #[derive(Debug, Clone)]
    struct RecordedCommand {
        server: ServerAddress,
        conn_id: usize,
        cursor_ids: Vec<i64>,
    }

    struct MockMongoServer {
        task: tokio::task::JoinHandle<()>,
    }

    impl Drop for MockMongoServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    impl MockMongoServer {
        async fn bind() -> (TcpListener, SocketAddr, ServerAddress) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let socket_addr = listener.local_addr().unwrap();
            let address = ServerAddress::Tcp {
                host: socket_addr.ip().to_string(),
                port: Some(socket_addr.port()),
            };
            (listener, socket_addr, address)
        }

        fn start(
            listener: TcpListener,
            address: ServerAddress,
            hello_reply: Document,
            next_cursor_id: Arc<AtomicI64>,
            find_tx: mpsc::UnboundedSender<RecordedCommand>,
            kill_tx: mpsc::UnboundedSender<RecordedCommand>,
        ) -> Self {
            let server_addr = address.clone();
            let next_conn_id = Arc::new(AtomicUsize::new(1));
            let task = tokio::spawn(async move {
                while let Ok((mut stream, _)) = listener.accept().await {
                    let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                    let hello_reply = hello_reply.clone();
                    let next_cursor_id = Arc::clone(&next_cursor_id);
                    let find_tx = find_tx.clone();
                    let kill_tx = kill_tx.clone();
                    let server_addr = server_addr.clone();
                    tokio::spawn(async move {
                        let mut reply_req_id: i32 = 1;
                        loop {
                            let mut header = [0u8; 16];
                            if stream.read_exact(&mut header).await.is_err() {
                                break;
                            }
                            let Ok(msg_len) = usize::try_from(i32::from_le_bytes(
                                header[0..4].try_into().unwrap(),
                            )) else {
                                break;
                            };
                            let req_id = i32::from_le_bytes(header[4..8].try_into().unwrap());
                            let op_code = i32::from_le_bytes(header[12..16].try_into().unwrap());
                            if msg_len < 16 || op_code != 2013 {
                                break;
                            }
                            let mut body = vec![0u8; msg_len - 16];
                            if stream.read_exact(&mut body).await.is_err() {
                                break;
                            }
                            // OP_MSG: 4-byte flags + 1-byte section kind (0) + BSON document.
                            if body.len() < 9 || body[4] != 0 {
                                break;
                            }
                            let Ok(doc_len) =
                                usize::try_from(i32::from_le_bytes(body[5..9].try_into().unwrap()))
                            else {
                                break;
                            };
                            let cmd_doc =
                                match RawDocumentBuf::from_bytes(body[5..5 + doc_len].to_vec()) {
                                    Ok(d) => d,
                                    Err(_) => break,
                                };
                            let cmd_name = cmd_doc
                                .into_iter()
                                .next()
                                .and_then(|r| r.ok())
                                .map(|(k, _)| crate::bson_compat::cstr_to_str(k).to_string())
                                .unwrap_or_default();

                            let reply_doc = match cmd_name.as_str() {
                                "hello" | "isMaster" | "ismaster" => hello_reply.clone(),
                                "find" => {
                                    let cursor_id = next_cursor_id.fetch_add(1, Ordering::Relaxed);
                                    let _ = find_tx.send(RecordedCommand {
                                        server: server_addr.clone(),
                                        conn_id,
                                        cursor_ids: vec![cursor_id],
                                    });
                                    doc! {
                                        "ok": 1,
                                        "cursor": {
                                            "id": cursor_id,
                                            "ns": "test.coll",
                                            "firstBatch": [{ "_id": 1 }],
                                        }
                                    }
                                }
                                "killCursors" => {
                                    let mut ids = Vec::new();
                                    if let Ok(arr) = cmd_doc.get_array("cursors") {
                                        for item in arr.into_iter().flatten() {
                                            if let Some(id) = item.as_i64() {
                                                ids.push(id);
                                            }
                                        }
                                    }
                                    let _ = kill_tx.send(RecordedCommand {
                                        server: server_addr.clone(),
                                        conn_id,
                                        cursor_ids: ids.clone(),
                                    });
                                    doc! {
                                        "ok": 1,
                                        "cursorsKilled": ids,
                                        "cursorsNotFound": [],
                                        "cursorsAlive": [],
                                        "cursorsUnknown": [],
                                    }
                                }
                                _ => doc! { "ok": 1 },
                            };

                            let raw_reply =
                                crate::bson_compat::serialize_to_raw_document_buf(&reply_doc)
                                    .unwrap();
                            let reply_bytes = raw_reply.as_bytes();
                            let total_len_usize = 16 + 4 + 1 + reply_bytes.len();
                            let total_len = i32::try_from(total_len_usize).unwrap();
                            let mut out = Vec::with_capacity(total_len_usize);
                            out.extend_from_slice(&total_len.to_le_bytes());
                            out.extend_from_slice(&reply_req_id.to_le_bytes());
                            out.extend_from_slice(&req_id.to_le_bytes());
                            out.extend_from_slice(&2013_i32.to_le_bytes());
                            out.extend_from_slice(&0_u32.to_le_bytes());
                            out.push(0_u8);
                            out.extend_from_slice(reply_bytes);
                            reply_req_id = reply_req_id.wrapping_add(1);
                            if stream.write_all(&out).await.is_err() {
                                break;
                            }
                        }
                    });
                }
            });
            Self { task }
        }
    }

    fn base_hello_doc() -> Document {
        doc! {
            "ok": 1,
            "helloOk": true,
            "minWireVersion": 0,
            "maxWireVersion": 21,
            "maxBsonObjectSize": 16_777_216_i32,
            "maxMessageSizeBytes": 48_000_000_i32,
            "maxWriteBatchSize": 100_000_i32,
            "logicalSessionTimeoutMinutes": 30_i32,
        }
    }

    fn mongos_hello_doc() -> Document {
        let mut d = base_hello_doc();
        d.insert("isWritablePrimary", true);
        d.insert("msg", "isdbgrid");
        d
    }

    async fn recv_recorded(rx: &mut mpsc::UnboundedReceiver<RecordedCommand>) -> RecordedCommand {
        tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .expect("timed out waiting for mock server command")
            .expect("mock server command channel closed")
    }

    /// Regression test: in a replica set, dropping a cursor opened on a secondary must send
    /// `killCursors` to that secondary rather than falling back to primary selection.
    #[tokio::test]
    async fn kill_cursors_targets_originating_secondary_in_replica_set() {
        let (p_listener, p_sock, p_addr) = MockMongoServer::bind().await;
        let (s_listener, s_sock, s_addr) = MockMongoServer::bind().await;

        let hosts = vec![p_sock.to_string(), s_sock.to_string()];

        let mut primary_hello = base_hello_doc();
        primary_hello.insert("isWritablePrimary", true);
        primary_hello.insert("setName", "rs0");
        primary_hello.insert("hosts", hosts.clone());
        primary_hello.insert("me", p_sock.to_string());

        let mut secondary_hello = base_hello_doc();
        secondary_hello.insert("isWritablePrimary", false);
        secondary_hello.insert("secondary", true);
        secondary_hello.insert("setName", "rs0");
        secondary_hello.insert("hosts", hosts);
        secondary_hello.insert("me", s_sock.to_string());

        let next_cursor_id = Arc::new(AtomicI64::new(100));
        let (find_tx, mut find_rx) = mpsc::unbounded_channel();
        let (kill_tx, mut kill_rx) = mpsc::unbounded_channel();

        let _primary = MockMongoServer::start(
            p_listener,
            p_addr.clone(),
            primary_hello,
            Arc::clone(&next_cursor_id),
            find_tx.clone(),
            kill_tx.clone(),
        );
        let _secondary = MockMongoServer::start(
            s_listener,
            s_addr.clone(),
            secondary_hello,
            Arc::clone(&next_cursor_id),
            find_tx,
            kill_tx,
        );

        let uri = format!("mongodb://{p_sock},{s_sock}/?replicaSet=rs0");
        let mut opts = ClientOptions::parse(&uri).await.unwrap();
        opts.server_selection_timeout = Some(Duration::from_secs(5));
        let client = Client::with_options(opts).unwrap();
        let coll = client.database("test").collection::<Document>("coll");
        let secondary_pref =
            SelectionCriteria::ReadPreference(ReadPreference::Secondary { options: None });

        // 1. RawBatchCursor
        {
            let cursor = coll
                .find(doc! {})
                .selection_criteria(secondary_pref.clone())
                .batch()
                .await
                .unwrap();
            let find_ev = recv_recorded(&mut find_rx).await;
            assert_eq!(find_ev.server, s_addr);
            drop(cursor);
            let kill_ev = recv_recorded(&mut kill_rx).await;
            assert_eq!(
                kill_ev.server, s_addr,
                "RawBatchCursor killCursors must target originating secondary, not primary"
            );
            assert_eq!(kill_ev.cursor_ids, find_ev.cursor_ids);
        }

        // 2. SessionRawBatchCursor
        {
            let mut session = client.start_session().await.unwrap();
            let cursor = coll
                .find(doc! {})
                .selection_criteria(secondary_pref.clone())
                .session(&mut session)
                .batch()
                .await
                .unwrap();
            let find_ev = recv_recorded(&mut find_rx).await;
            assert_eq!(find_ev.server, s_addr);
            drop(cursor);
            let kill_ev = recv_recorded(&mut kill_rx).await;
            assert_eq!(
                kill_ev.server, s_addr,
                "SessionRawBatchCursor killCursors must target originating secondary, not primary"
            );
            assert_eq!(kill_ev.cursor_ids, find_ev.cursor_ids);
        }

        // 3. Cursor<Document>
        {
            let cursor = coll
                .find(doc! {})
                .selection_criteria(secondary_pref.clone())
                .await
                .unwrap();
            let find_ev = recv_recorded(&mut find_rx).await;
            assert_eq!(find_ev.server, s_addr);
            drop(cursor);
            let kill_ev = recv_recorded(&mut kill_rx).await;
            assert_eq!(
                kill_ev.server, s_addr,
                "Cursor killCursors must target originating secondary, not primary"
            );
            assert_eq!(kill_ev.cursor_ids, find_ev.cursor_ids);
        }

        // 4. SessionCursor<Document>
        {
            let mut session = client.start_session().await.unwrap();
            let cursor = coll
                .find(doc! {})
                .selection_criteria(secondary_pref)
                .session(&mut session)
                .await
                .unwrap();
            let find_ev = recv_recorded(&mut find_rx).await;
            assert_eq!(find_ev.server, s_addr);
            drop(cursor);
            let kill_ev = recv_recorded(&mut kill_rx).await;
            assert_eq!(
                kill_ev.server, s_addr,
                "SessionCursor killCursors must target originating secondary, not primary"
            );
            assert_eq!(kill_ev.cursor_ids, find_ev.cursor_ids);
        }

        tokio::time::timeout(Duration::from_secs(5), client.shutdown())
            .await
            .expect("client.shutdown() timed out");
    }

    /// Regression test: in a multi-mongos sharded topology, every dropped cursor must send
    /// `killCursors` to the exact mongos that created it (preventing orphaned cursors).
    #[tokio::test]
    async fn kill_cursors_targets_originating_mongos_in_sharded_cluster() {
        let (m0_listener, m0_sock, m0_addr) = MockMongoServer::bind().await;
        let (m1_listener, m1_sock, m1_addr) = MockMongoServer::bind().await;

        let next_cursor_id = Arc::new(AtomicI64::new(1000));
        let (find_tx, mut find_rx) = mpsc::unbounded_channel();
        let (kill_tx, mut kill_rx) = mpsc::unbounded_channel();

        let _m0 = MockMongoServer::start(
            m0_listener,
            m0_addr.clone(),
            mongos_hello_doc(),
            Arc::clone(&next_cursor_id),
            find_tx.clone(),
            kill_tx.clone(),
        );
        let _m1 = MockMongoServer::start(
            m1_listener,
            m1_addr.clone(),
            mongos_hello_doc(),
            Arc::clone(&next_cursor_id),
            find_tx,
            kill_tx,
        );

        let uri = format!("mongodb://{m0_sock},{m1_sock}/");
        let mut opts = ClientOptions::parse(&uri).await.unwrap();
        opts.server_selection_timeout = Some(Duration::from_secs(5));
        let client = Client::with_options(opts).unwrap();
        let coll = client.database("test").collection::<Document>("coll");

        let mut expected_owner: HashMap<i64, ServerAddress> = HashMap::new();

        // 10 RawBatchCursor drops + 10 SessionRawBatchCursor drops across the 2 mongos servers.
        // Scope `session` so it drops before `client.shutdown()` waits on async drop tokens.
        {
            let mut session = client.start_session().await.unwrap();
            for i in 0..20 {
                if i % 2 == 0 {
                    let cursor = coll.find(doc! {}).batch().await.unwrap();
                    let find_ev = recv_recorded(&mut find_rx).await;
                    expected_owner.insert(find_ev.cursor_ids[0], find_ev.server.clone());
                    drop(cursor);
                } else {
                    let cursor = coll
                        .find(doc! {})
                        .session(&mut session)
                        .batch()
                        .await
                        .unwrap();
                    let find_ev = recv_recorded(&mut find_rx).await;
                    expected_owner.insert(find_ev.cursor_ids[0], find_ev.server.clone());
                    drop(cursor);
                }
                let kill_ev = recv_recorded(&mut kill_rx).await;
                let cursor_id = kill_ev.cursor_ids[0];
                let owner = expected_owner.get(&cursor_id).unwrap();
                assert_eq!(
                    &kill_ev.server, owner,
                    "cursor {cursor_id} was opened on {owner} but killCursors was sent to {}",
                    kill_ev.server
                );
            }
        }

        tokio::time::timeout(Duration::from_secs(5), client.shutdown())
            .await
            .expect("client.shutdown() timed out");
    }

    /// Verifies that an explicit `set_drop_address` override (used by ChangeStream resume)
    /// takes precedence over the cursor's originating address.
    #[tokio::test]
    async fn kill_cursors_honors_explicit_set_drop_address_override() {
        let (m0_listener, m0_sock, m0_addr) = MockMongoServer::bind().await;
        let (m1_listener, m1_sock, m1_addr) = MockMongoServer::bind().await;

        let next_cursor_id = Arc::new(AtomicI64::new(2000));
        let (find_tx, mut find_rx) = mpsc::unbounded_channel();
        let (kill_tx, mut kill_rx) = mpsc::unbounded_channel();

        let _m0 = MockMongoServer::start(
            m0_listener,
            m0_addr.clone(),
            mongos_hello_doc(),
            Arc::clone(&next_cursor_id),
            find_tx.clone(),
            kill_tx.clone(),
        );
        let _m1 = MockMongoServer::start(
            m1_listener,
            m1_addr.clone(),
            mongos_hello_doc(),
            Arc::clone(&next_cursor_id),
            find_tx,
            kill_tx,
        );

        let uri = format!("mongodb://{m0_sock},{m1_sock}/");
        let mut opts = ClientOptions::parse(&uri).await.unwrap();
        opts.server_selection_timeout = Some(Duration::from_secs(5));
        let client = Client::with_options(opts).unwrap();
        let coll = client.database("test").collection::<Document>("coll");

        // RawBatchCursor override
        {
            let mut cursor = coll.find(doc! {}).batch().await.unwrap();
            let find_ev = recv_recorded(&mut find_rx).await;
            let override_addr = if find_ev.server == m0_addr {
                m1_addr.clone()
            } else {
                m0_addr.clone()
            };
            cursor.set_drop_address(override_addr.clone());
            drop(cursor);
            let kill_ev = recv_recorded(&mut kill_rx).await;
            assert_eq!(kill_ev.server, override_addr);
            assert_eq!(kill_ev.cursor_ids, find_ev.cursor_ids);
        }

        // SessionRawBatchCursor override
        {
            let mut session = client.start_session().await.unwrap();
            let mut cursor = coll
                .find(doc! {})
                .session(&mut session)
                .batch()
                .await
                .unwrap();
            let find_ev = recv_recorded(&mut find_rx).await;
            let override_addr = if find_ev.server == m0_addr {
                m1_addr.clone()
            } else {
                m0_addr.clone()
            };
            cursor.set_drop_address(override_addr.clone());
            drop(cursor);
            let kill_ev = recv_recorded(&mut kill_rx).await;
            assert_eq!(kill_ev.server, override_addr);
            assert_eq!(kill_ev.cursor_ids, find_ev.cursor_ids);
        }

        tokio::time::timeout(Duration::from_secs(5), client.shutdown())
            .await
            .expect("client.shutdown() timed out");
    }

    /// Verifies that in a load-balanced topology, dropping a cursor still executes `killCursors`
    /// over its pinned connection without error.
    #[tokio::test]
    async fn kill_cursors_preserves_pinned_connection_in_load_balanced_topology() {
        let (lb_listener, lb_sock, lb_addr) = MockMongoServer::bind().await;

        let mut lb_hello = mongos_hello_doc();
        lb_hello.insert("serviceId", ObjectId::new());

        let next_cursor_id = Arc::new(AtomicI64::new(3000));
        let (find_tx, mut find_rx) = mpsc::unbounded_channel();
        let (kill_tx, mut kill_rx) = mpsc::unbounded_channel();

        let _lb = MockMongoServer::start(
            lb_listener,
            lb_addr.clone(),
            lb_hello,
            Arc::clone(&next_cursor_id),
            find_tx,
            kill_tx,
        );

        let uri = format!("mongodb://{lb_sock}/?loadBalanced=true");
        let mut opts = ClientOptions::parse(&uri).await.unwrap();
        opts.server_selection_timeout = Some(Duration::from_secs(5));
        let client = Client::with_options(opts).unwrap();
        let coll = client.database("test").collection::<Document>("coll");

        let cursor = coll.find(doc! {}).batch().await.unwrap();
        let find_ev = recv_recorded(&mut find_rx).await;
        assert_eq!(find_ev.server, lb_addr);
        drop(cursor);

        let kill_ev = recv_recorded(&mut kill_rx).await;
        assert_eq!(kill_ev.server, lb_addr);
        assert_eq!(
            kill_ev.conn_id, find_ev.conn_id,
            "loadBalanced cursor killCursors must reuse the pinned connection"
        );
        assert_eq!(kill_ev.cursor_ids, find_ev.cursor_ids);

        tokio::time::timeout(Duration::from_secs(5), client.shutdown())
            .await
            .expect("client.shutdown() timed out");
    }
}

#[derive(Debug)]
pub(super) struct ImplicitClientSessionHandle(pub(super) Option<ClientSession>);

impl ImplicitClientSessionHandle {
    fn take_implicit_session(&mut self) -> Option<ClientSession> {
        self.0.take()
    }
}

impl ClientSessionHandle<'_> for ImplicitClientSessionHandle {
    fn is_implicit(&self) -> bool {
        true
    }

    fn borrow_mut(&mut self) -> Option<&mut ClientSession> {
        self.0.as_mut()
    }
}

pub(super) struct ExplicitClientSessionHandle<'a>(pub(super) &'a mut ClientSession);

impl<'a> ClientSessionHandle<'a> for ExplicitClientSessionHandle<'a> {
    fn is_implicit(&self) -> bool {
        false
    }

    fn borrow_mut(&mut self) -> Option<&mut ClientSession> {
        Some(self.0)
    }
}

pub(super) trait ClientSessionHandle<'a>: Send + 'a {
    fn is_implicit(&self) -> bool;

    fn borrow_mut(&mut self) -> Option<&mut ClientSession>;
}
