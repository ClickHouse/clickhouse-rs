use std::time::Duration;

use hyper::Request;
use hyper_util::{
    client::legacy::{
        Client, Client as HyperClient, ResponseFuture,
        connect::{Connect, HttpConnector},
    },
    rt::TokioExecutor,
};

use crate::request_body::RequestBody;

/// A trait for underlying HTTP client.
///
/// Firstly, now it is implemented only for
/// `hyper_util::client::legacy::Client`, it's impossible to use another HTTP
/// client.
///
/// Secondly, although it's stable in terms of semver, it will be changed in the
/// future (e.g. to support more runtimes, not only tokio). Thus, prefer to open
/// a feature request instead of implementing this trait manually.
pub trait HttpClient: sealed::Sealed + Send + Sync + 'static {
    fn request(&self, req: Request<RequestBody>) -> ResponseFuture;
}

impl<C> HttpClient for Client<C, RequestBody>
where
    C: Connect + Clone + Send + Sync + 'static,
{
    fn request(&self, req: Request<RequestBody>) -> ResponseFuture {
        self.request(req)
    }
}

impl<C> sealed::Sealed for Client<C, RequestBody> {}

// === Default ===

const TCP_KEEPALIVE: Duration = Duration::from_secs(60);

// ClickHouse uses 3s by default.
// See https://github.com/ClickHouse/ClickHouse/blob/368cb74b4d222dc5472a7f2177f6bb154ebae07a/programs/server/config.xml#L201
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) fn default() -> impl HttpClient {
    build_http_client(default_connector())
}

fn build_http_client<C: Connect + Clone>(connector: C) -> HyperClient<C, RequestBody> {
    HyperClient::builder(TokioExecutor::new())
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .build(connector)
}

#[cfg(feature = "native-tls")]
type DefaultConnector = hyper_tls::HttpsConnector<HttpConnector>;

#[cfg(not(feature = "native-tls"))]
#[cfg(any(feature = "rustls-tls-aws-lc", feature = "rustls-tls-ring"))]
type DefaultConnector = hyper_rustls::HttpsConnector<HttpConnector>;

#[cfg(not(any(
    feature = "native-tls",
    feature = "rustls-tls-aws-lc",
    feature = "rustls-tls-ring",
)))]
type DefaultConnector = HttpConnector;

fn default_connector() -> DefaultConnector {
    let mut connector = HttpConnector::new();

    // TODO: make configurable in `Client::builder()`.
    connector.set_keepalive(Some(TCP_KEEPALIVE));

    connector.enforce_http(!cfg!(any(
        feature = "native-tls",
        feature = "rustls-tls-aws-lc",
        feature = "rustls-tls-ring",
    )));

    #[cfg(feature = "native-tls")]
    let connector = hyper_tls::HttpsConnector::new_with_connector(connector);

    #[cfg(all(feature = "rustls-tls-aws-lc", not(feature = "native-tls")))]
    let connector =
        prepare_hyper_rustls_connector(connector, rustls::crypto::aws_lc_rs::default_provider());

    #[allow(deprecated)]
    #[cfg(all(
        feature = "rustls-tls-ring",
        not(feature = "rustls-tls-aws-lc"),
        not(feature = "native-tls"),
    ))]
    let connector =
        prepare_hyper_rustls_connector(connector, rustls::crypto::ring::default_provider());

    connector
}

#[cfg(not(feature = "native-tls"))]
#[cfg(any(feature = "rustls-tls-aws-lc", feature = "rustls-tls-ring"))]
fn prepare_hyper_rustls_connector(
    connector: HttpConnector,
    provider: rustls::crypto::CryptoProvider,
) -> hyper_rustls::HttpsConnector<HttpConnector> {
    #[cfg(not(feature = "rustls-tls-webpki-roots"))]
    #[cfg(not(feature = "rustls-tls-native-roots"))]
    compile_error!(
        "`rustls-tls-aws-lc` and `rustls-tls-ring` features require either \
         `rustls-tls-webpki-roots` or `rustls-tls-native-roots` feature to be enabled"
    );

    #[cfg(feature = "rustls-tls-native-roots")]
    let builder = hyper_rustls::HttpsConnectorBuilder::new()
        .with_provider_and_native_roots(provider)
        .unwrap();

    #[cfg(all(
        feature = "rustls-tls-webpki-roots",
        not(feature = "rustls-tls-native-roots")
    ))]
    let builder = hyper_rustls::HttpsConnectorBuilder::new()
        .with_provider_and_webpki_roots(provider)
        .unwrap();

    builder
        .https_or_http()
        .enable_http1()
        .wrap_connector(connector)
}

mod sealed {
    pub trait Sealed {}
}

#[cfg(test)]
mod tests {
    use crate::error::Error;
    use std::error::Error as StdError;

    /// `<provider>/<region>` of a host name `<id>.<region>.<provider>.clickhouse.cloud`,
    /// else `unknown`.
    fn cloud_location(host: &str) -> String {
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        let labels: Vec<&str> = host.split('.').collect();
        match labels.as_slice() {
            [id, region, provider, "clickhouse", "cloud"]
                if !id.is_empty() && !region.is_empty() && !provider.is_empty() =>
            {
                format!("{provider}/{region}")
            }
            _ => "unknown".to_owned(),
        }
    }

    /// The text with the password, the host name (without regard to ASCII
    /// case and to a final dot), and each other name with a dot (a DNS name of
    /// a certificate, an IPv4 address) replaced. An IPv6 address stays: the
    /// certificates of Cloud have DNS names, and the connect errors of
    /// `hyper-util` do not show the address.
    fn redacted(text: &str, host: &str, password: &str) -> String {
        let text = if password.is_empty() {
            text.to_owned()
        } else {
            text.replace(password, "<password>")
        };
        let host = host.trim_end_matches('.').to_ascii_lowercase();
        let text = if host.is_empty() {
            text
        } else {
            // ASCII lowercase keeps the byte offsets of `text`.
            let lowercase = text.to_ascii_lowercase();
            let mut result = String::with_capacity(text.len());
            let mut end = 0;
            for (start, _) in lowercase.match_indices(host.as_str()) {
                result.push_str(&text[end..start]);
                result.push_str("<host>");
                end = start + host.len();
            }
            result.push_str(&text[end..]);
            result
        };

        let is_name_char = |c: char| c.is_ascii_alphanumeric() || "-_*.".contains(c);
        let mut result = String::with_capacity(text.len());
        let mut name = String::new();
        for c in text.chars().chain(std::iter::once('\0')) {
            if is_name_char(c) {
                name.push(c);
                continue;
            }
            if name.trim_matches('.').contains('.') {
                result.push_str("<name>");
            } else {
                result.push_str(&name);
            }
            name.clear();
            if c != '\0' {
                result.push(c);
            }
        }
        result
    }

    /// The text of an error and of its sources. A source whose text the
    /// text already ends with (an error that shows its source) is left out.
    fn error_chain(err: &(dyn StdError + 'static)) -> String {
        let mut text = err.to_string();
        let mut source = err.source();
        while let Some(cause) = source {
            let cause_text = cause.to_string();
            if !text.ends_with(&cause_text) {
                text.push_str(": ");
                text.push_str(&cause_text);
            }
            source = cause.source();
        }
        text
    }

    /// The code of an error response of the server (`Code: <digits>`), else
    /// `unknown`. The other text of the response is not shown: it can name a
    /// user, a host or an address.
    fn response_code(response: &str) -> &str {
        response
            .split_once("Code: ")
            .and_then(|(_, rest)| rest.split(|c: char| !c.is_ascii_digit()).next())
            .filter(|code| !code.is_empty())
            .unwrap_or("unknown")
    }

    /// What a failure message shows of an error of a query. The text of an
    /// error of the connection or of the URL (`hyper`, `rustls`, I/O, `url`)
    /// is shown with `redacted()`. The text of the other errors can come from
    /// the server (an exception, a header, a type name, data), so only their
    /// kind is shown.
    fn error_text(err: &Error, host: &str, password: &str) -> String {
        match err {
            Error::Network(_) | Error::TimedOut | Error::InvalidParams(_) => {
                redacted(&error_chain(err), host, password)
            }
            _ => {
                let debug = format!("{err:?}");
                let kind = debug
                    .split(|c: char| !c.is_ascii_alphanumeric())
                    .next()
                    .unwrap_or_default();
                format!("a `{kind}` error (its text is not shown)")
            }
        }
    }

    #[test]
    fn location_of_host_names() {
        for (host, expected) in [
            ("abc123.us-east-1.aws.clickhouse.cloud", "aws/us-east-1"),
            (
                "abc123.europe-west4.gcp.clickhouse.cloud",
                "gcp/europe-west4",
            ),
            ("abc123.eastus2.azure.clickhouse.cloud", "azure/eastus2"),
            ("ABC123.US-EAST-1.AWS.ClickHouse.Cloud.", "aws/us-east-1"),
            ("abc123.us-east-1.vpce.aws.clickhouse.cloud", "unknown"),
            ("abc123..aws.clickhouse.cloud", "unknown"),
            ("abc123.clickhouse.cloud", "unknown"),
            (
                "abc123.us-east-1.aws.clickhouse.cloud.example.com",
                "unknown",
            ),
            ("localhost", "unknown"),
        ] {
            assert_eq!(cloud_location(host), expected, "{host}");
        }
    }

    #[test]
    fn redaction() {
        let text = r#"name "abc123.us-east-1.aws.clickhouse.cloud"; Secret1., SECRET1."#;
        assert_eq!(
            redacted(text, "ABC123.us-east-1.AWS.clickhouse.cloud.", "Secret1."),
            r#"name "<host>"; <password>, SECRET1."#,
        );
        assert_eq!(redacted("...", "", "..."), "<password>");
        assert_eq!(
            redacted("pw-Host.example", "host.example", "pw-Host.example"),
            "<password>"
        );
        assert_eq!(redacted("abc", "", ""), "abc");
        assert_eq!(
            redacted(
                r#"not valid for name "<host>"; only valid for DnsName("*.us-east-1.aws.clickhouse.cloud"), 10.1.2.3:8443."#,
                "",
                "",
            ),
            r#"not valid for name "<host>"; only valid for DnsName("<name>"), <name>:8443."#,
        );
        assert_eq!(
            redacted("client error (Connect): connection refused...", "", ""),
            "client error (Connect): connection refused...",
        );
    }

    #[test]
    fn text_of_query_errors() {
        let host = "abc123.us-east-1.aws.clickhouse.cloud";
        let network = Error::Network(Box::new(std::io::Error::other(
            r#"invalid peer certificate: certificate not valid for name "abc123.us-east-1.aws.clickhouse.cloud"; certificate is only valid for DnsName("*.example.net")"#,
        )));
        assert_eq!(
            error_text(&network, host, "Secret1"),
            r#"network error: invalid peer certificate: certificate not valid for name "<host>"; certificate is only valid for DnsName("<name>")"#,
        );
        assert_eq!(
            error_text(&Error::TimedOut, host, "Secret1"),
            "timeout expired"
        );

        // Text that the server sent: an exception, a header, a type name, row data.
        for (err, kind) in [
            (
                Error::BadResponse(
                    "Code: 516. DB::Exception: alice: Authentication failed".to_owned(),
                ),
                "BadResponse",
            ),
            (
                Error::Other("the server sent the result in the `alice` format".into()),
                "Other",
            ),
            (
                Error::SchemaMismatch("column alice: type String".to_owned()),
                "SchemaMismatch",
            ),
            (Error::Custom("invalid value: alice".to_owned()), "Custom"),
            (
                Error::DataFormat(Box::new(std::io::Error::other("alice"))),
                "DataFormat",
            ),
            (
                Error::Decompression("unknown `Content-Encoding`: \"alice\"".into()),
                "Decompression",
            ),
            (Error::Compression("alice".into()), "Compression"),
            (
                Error::InvalidColumnsHeader("type alice".into()),
                "InvalidColumnsHeader",
            ),
            (Error::Unsupported("alice".to_owned()), "Unsupported"),
        ] {
            let text = error_text(&err, host, "Secret1");
            assert_eq!(text, format!("a `{kind}` error (its text is not shown)"));
        }
    }

    #[test]
    fn code_of_error_responses() {
        for (response, code) in [
            (
                "Code: 516. DB::Exception: alice: Authentication failed. \
                 (AUTHENTICATION_FAILED) (version 25.8.1.1 (official build))",
                "516",
            ),
            (
                "Code: 194. DB::Exception: user abc.example.net: password is incorrect",
                "194",
            ),
            ("no route for alice at edge-7.internal.example", "unknown"),
            (
                "Moved to https://alice:pw@other.example.net/next",
                "unknown",
            ),
            ("the end of the text: Code: ", "unknown"),
            ("", "unknown"),
        ] {
            assert_eq!(response_code(response), code, "{response}");
        }
    }

    /// Tests of the TLS handshake of the rustls connector. The `test-cloud` CI
    /// job runs the tests of this module (filter `handshake::`) with aws-lc-rs
    /// in its step "TLS handshake", which accepts only handshakes with a hybrid
    /// group, and the tests that need no server with `ring` in its step
    /// "TLS handshake (ring)".
    ///
    /// `cloud_tls13_key_exchange_group` runs only with
    /// `CLICKHOUSE_TEST_ENVIRONMENT=cloud`. It sends a query through the TLS
    /// connector of `default()` and records the TLS version, the key exchange
    /// group and the kind of handshake of each connection. The query must use
    /// exactly one connection. An error response of the server to the query
    /// (for example, an authentication error) does not fail the test: the
    /// server sends it after a complete handshake. The test requires TLS 1.3
    /// and, with a crypto provider that offers a hybrid post-quantum group by
    /// default (aws-lc-rs), a hybrid group of the default offer, such as
    /// `X25519MLKEM768`: a Cloud endpoint that selects a classical group fails
    /// the test (`strict=1` in its log line). With a provider without hybrid
    /// support (`ring`, `strict=0`), the handshake must use a classical group
    /// that a server can select from the default offer: a group of a key
    /// share, or, after a `HelloRetryRequest`, a supported group.
    ///
    /// The group of one handshake cannot show the offer of the client, so
    /// `client_hello_of_client_default` (no server) checks the fixed table of
    /// `backend()` against the default offer of the provider, and compares the
    /// TLS versions, the supported groups and the key share groups of the first
    /// `ClientHello` of `Client::default()` (sent to a local listener) with the
    /// ones of a rustls client with the default settings of the provider. It
    /// requires `X25519` (the classical fallback) in the offer, and a key share
    /// for `X25519MLKEM768` when the provider has hybrid support. The client of
    /// the Cloud test must send the same `ClientHello` as `Client::default()`,
    /// random values aside.
    ///
    /// There are no such tests for `native-tls`: `hyper-tls` does not give the
    /// negotiated group. The `test-cloud` CI job uses `rustls-tls`.
    #[cfg(not(feature = "native-tls"))]
    #[cfg(any(feature = "rustls-tls-aws-lc", feature = "rustls-tls-ring"))]
    mod handshake {
        use super::{cloud_location, error_text, response_code};
        use crate::http_client::{build_http_client, default_connector};
        use hyper::Uri;
        use hyper_rustls::{HttpsConnector, MaybeHttpsStream};
        use hyper_util::client::legacy::connect::HttpConnector;
        use rustls::{
            ClientConfig, ClientConnection, HandshakeKind, NamedGroup, ProtocolVersion,
            RootCertStore, crypto::CryptoProvider, pki_types::ServerName,
        };
        use std::{
            env::VarError,
            future::Future,
            pin::Pin,
            sync::{
                Arc, Mutex,
                atomic::{AtomicUsize, Ordering},
            },
            task::{Context, Poll},
            time::Duration,
        };
        use tokio::{io::AsyncReadExt, net::TcpListener};
        use tower_service::Service;

        type Handshake = (
            Option<ProtocolVersion>,
            Option<NamedGroup>,
            Option<HandshakeKind>,
        );

        /// A Cloud service can need some time to wake up.
        const QUERY_TIMEOUT: Duration = Duration::from_secs(120);

        /// The time for the first TLS record to a local listener.
        const LOCAL_TIMEOUT: Duration = Duration::from_secs(10);

        /// The hybrid post-quantum groups.
        const HYBRID_GROUPS: [NamedGroup; 3] = [
            NamedGroup::X25519MLKEM768,
            NamedGroup::secp256r1MLKEM768,
            NamedGroup::secp384r1MLKEM1024,
        ];

        /// Wraps the connector, counts the connection attempts, and records the
        /// TLS parameters of each connection.
        #[derive(Clone)]
        struct RecordHandshakes {
            inner: HttpsConnector<HttpConnector>,
            attempts: Arc<AtomicUsize>,
            handshakes: Arc<Mutex<Vec<Handshake>>>,
        }

        impl Service<Uri> for RecordHandshakes {
            type Response = <HttpsConnector<HttpConnector> as Service<Uri>>::Response;
            type Error = <HttpsConnector<HttpConnector> as Service<Uri>>::Error;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                self.inner.poll_ready(cx)
            }

            fn call(&mut self, uri: Uri) -> Self::Future {
                self.attempts.fetch_add(1, Ordering::SeqCst);
                let connecting = self.inner.call(uri);
                let handshakes = Arc::clone(&self.handshakes);
                Box::pin(async move {
                    let stream = connecting.await?;
                    let handshake = match &stream {
                        MaybeHttpsStream::Https(tls) => {
                            let (_, conn) = tls.inner().get_ref();
                            let group = conn.negotiated_key_exchange_group().map(|g| g.name());
                            (conn.protocol_version(), group, conn.handshake_kind())
                        }
                        MaybeHttpsStream::Http(_) => (None, None, None),
                    };
                    handshakes.lock().unwrap().push(handshake);
                    Ok(stream)
                })
            }
        }

        /// The crypto provider that `default_connector()` selects: its name,
        /// whether it offers a hybrid post-quantum group such as
        /// `X25519MLKEM768` by default (a fixed table, which
        /// `client_hello_of_client_default` checks), and the provider with its
        /// default settings.
        #[cfg(feature = "rustls-tls-aws-lc")]
        fn backend() -> (&'static str, bool, CryptoProvider) {
            (
                "aws-lc-rs",
                true,
                rustls::crypto::aws_lc_rs::default_provider(),
            )
        }

        #[allow(deprecated)]
        #[cfg(not(feature = "rustls-tls-aws-lc"))]
        fn backend() -> (&'static str, bool, CryptoProvider) {
            ("ring", false, rustls::crypto::ring::default_provider())
        }

        /// What a `ClientHello` offers.
        #[derive(Debug, PartialEq)]
        struct Offer {
            versions: Vec<ProtocolVersion>,
            groups: Vec<NamedGroup>,
            key_shares: Vec<NamedGroup>,
        }

        /// The `ClientHello` message at the start of the TLS records of a
        /// client (a message can span records). `None` if the records hold no
        /// `ClientHello`, or not all of it.
        fn client_hello(mut records: &[u8]) -> Option<Vec<u8>> {
            let mut message = Vec::new();
            loop {
                let header = records.get(..5)?;
                // A handshake record (22).
                if header[0] != 22 {
                    return None;
                }
                let len = usize::from(u16::from_be_bytes([header[3], header[4]]));
                message.extend_from_slice(records.get(5..5 + len)?);
                records = &records[5 + len..];
                // A `ClientHello` (1) and its length of 3 bytes.
                match message.as_slice() {
                    [1, a, b, c, ..] => {
                        let len = usize::from(*a) << 16 | usize::from(*b) << 8 | usize::from(*c);
                        if message.len() >= 4 + len {
                            message.truncate(4 + len);
                            return Some(message);
                        }
                    }
                    [] | [1] | [1, _] | [1, _, _] => {}
                    _ => return None,
                }
            }
        }

        /// What a `ClientHello` message offers.
        fn offer(hello: &[u8]) -> Option<Offer> {
            fn take<'a>(input: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
                let (head, tail) = (input.get(..len)?, input.get(len..)?);
                *input = tail;
                Some(head)
            }
            fn byte(input: &mut &[u8]) -> Option<u8> {
                Some(take(input, 1)?[0])
            }
            fn number(input: &mut &[u8]) -> Option<u16> {
                let bytes = take(input, 2)?;
                Some(u16::from_be_bytes([bytes[0], bytes[1]]))
            }
            fn vector<'a>(input: &mut &'a [u8], len: Option<u16>) -> Option<&'a [u8]> {
                take(input, usize::from(len?))
            }

            let mut input = hello;
            take(&mut input, 4)?; // the type and the length of the message
            take(&mut input, 2 + 32)?; // the legacy version and the random
            let len = byte(&mut input).map(u16::from);
            vector(&mut input, len)?; // the session ID
            let len = number(&mut input);
            vector(&mut input, len)?; // the cipher suites
            let len = byte(&mut input).map(u16::from);
            vector(&mut input, len)?; // the compression methods
            let len = number(&mut input);
            let mut extensions = vector(&mut input, len)?;

            let mut offer = Offer {
                versions: Vec::new(),
                groups: Vec::new(),
                key_shares: Vec::new(),
            };
            while !extensions.is_empty() {
                let kind = number(&mut extensions)?;
                let len = number(&mut extensions);
                let mut data = vector(&mut extensions, len)?;
                match kind {
                    // supported_groups
                    10 => {
                        let len = number(&mut data);
                        let mut list = vector(&mut data, len)?;
                        while !list.is_empty() {
                            offer.groups.push(NamedGroup::from(number(&mut list)?));
                        }
                    }
                    // supported_versions
                    43 => {
                        let len = byte(&mut data).map(u16::from);
                        let mut list = vector(&mut data, len)?;
                        while !list.is_empty() {
                            offer
                                .versions
                                .push(ProtocolVersion::from(number(&mut list)?));
                        }
                    }
                    // key_share
                    51 => {
                        let len = number(&mut data);
                        let mut list = vector(&mut data, len)?;
                        while !list.is_empty() {
                            let group = number(&mut list)?;
                            let len = number(&mut list);
                            vector(&mut list, len)?;
                            offer.key_shares.push(NamedGroup::from(group));
                        }
                    }
                    _ => {}
                }
            }
            Some(offer)
        }

        /// The parts of a `ClientHello` message, with its random values set to
        /// zero (the random, the session ID, the keys of the key shares), and
        /// its extensions sorted (rustls sends them in a random order). Two
        /// clients with the same TLS settings send the same shape to a server
        /// name.
        type Shape = (Vec<u8>, Vec<(usize, Vec<u8>)>);

        fn shape(hello: &[u8]) -> Option<Shape> {
            let number = |bytes: &[u8], at: usize| -> Option<usize> {
                let bytes = bytes.get(at..at + 2)?;
                Some(usize::from(u16::from_be_bytes([bytes[0], bytes[1]])))
            };
            let mut head = hello.to_vec();
            let mut at = 4 + 2; // the type, the length and the legacy version
            head.get_mut(at..at + 32)?.fill(0); // the random
            at += 32;
            let len = usize::from(*hello.get(at)?);
            head.get_mut(at + 1..at + 1 + len)?.fill(0); // the session ID
            at += 1 + len;
            at += 2 + number(hello, at)?; // the cipher suites
            at += 1 + usize::from(*hello.get(at)?); // the compression methods
            let end = at + 2 + number(hello, at)?;
            at += 2;
            head.truncate(at);

            let mut extensions = Vec::new();
            while at < end {
                let (kind, len) = (number(hello, at)?, number(hello, at + 2)?);
                at += 4;
                let mut data = hello.get(at..at + len)?.to_vec();
                // key_share: a list of a group, the length of a key, a key.
                if kind == 51 {
                    let mut share = 2;
                    while share < len {
                        let key_len = number(&data, share + 2)?;
                        data.get_mut(share + 4..share + 4 + key_len)?.fill(0);
                        share += 4 + key_len;
                    }
                }
                extensions.push((kind, data));
                at += len;
            }
            extensions.sort();
            (at == end && end == hello.len()).then_some((head, extensions))
        }

        /// A rustls client configuration with the default settings of the provider.
        fn default_config(provider: CryptoProvider) -> Option<ClientConfig> {
            Some(
                ClientConfig::builder_with_provider(Arc::new(provider))
                    .with_safe_default_protocol_versions()
                    .ok()?
                    .with_root_certificates(RootCertStore::empty())
                    .with_no_client_auth(),
            )
        }

        /// The TLS records that a rustls client sends first.
        fn first_flight(config: ClientConfig, name: &str) -> Option<Vec<u8>> {
            let name = ServerName::try_from(name.to_owned()).ok()?;
            let mut conn = ClientConnection::new(Arc::new(config), name).ok()?;
            let mut records = Vec::new();
            while conn.wants_write() {
                conn.write_tls(&mut records).ok()?;
            }
            Some(records)
        }

        /// A client like `Client::default()`, with the connector of `default()`
        /// in `RecordHandshakes`.
        fn recording_client(
            attempts: &Arc<AtomicUsize>,
            handshakes: &Arc<Mutex<Vec<Handshake>>>,
        ) -> crate::Client {
            let connector = RecordHandshakes {
                inner: default_connector(),
                attempts: Arc::clone(attempts),
                handshakes: Arc::clone(handshakes),
            };
            crate::Client::with_http_client(build_http_client(connector))
        }

        /// The `ClientHello` message that a client sends for a query to a
        /// local listener, with the server name `localhost`.
        async fn local_client_hello(client: crate::Client) -> Option<Vec<u8>> {
            let listener = TcpListener::bind("127.0.0.1:0").await.ok()?;
            let url = format!("https://localhost:{}", listener.local_addr().ok()?.port());
            let hello = async {
                let (mut tcp, _) = listener.accept().await.ok()?;
                let mut records = Vec::new();
                let mut buffer = [0; 4096];
                loop {
                    if let Some(hello) = client_hello(&records) {
                        // The connection closes here, and the query fails.
                        return Some(hello);
                    }
                    let len = tcp.read(&mut buffer).await.ok()?;
                    if len == 0 {
                        return None;
                    }
                    records.extend_from_slice(&buffer[..len]);
                }
            };
            let client = client.with_url(url);
            let query = client.query("SELECT 1").fetch_one::<u8>();
            let (hello, _) =
                tokio::time::timeout(LOCAL_TIMEOUT, async { tokio::join!(hello, query) })
                    .await
                    .ok()?;
            hello
        }

        /// The offer of a rustls client with the default settings of the provider.
        fn default_offer(provider: CryptoProvider) -> Offer {
            let offer = default_config(provider)
                .and_then(|config| first_flight(config, "localhost"))
                .and_then(|records| client_hello(&records))
                .and_then(|hello| offer(&hello))
                .expect("cannot read the ClientHello of a default rustls client");
            assert!(
                !offer.key_shares.is_empty()
                    && offer
                        .key_shares
                        .iter()
                        .all(|group| offer.groups.contains(group)),
                "a default rustls client offers {offer:?}"
            );
            offer
        }

        /// The part of the Cloud test that needs no server: the table of
        /// `backend()`, and the `ClientHello` of `Client::default()` and of the
        /// client of the Cloud test, sent to a local listener.
        #[tokio::test]
        async fn client_hello_of_client_default() {
            let (provider_name, hybrid, provider) = backend();
            let default_offer = default_offer(provider);
            let offers_hybrid = default_offer
                .groups
                .iter()
                .any(|group| HYBRID_GROUPS.contains(group));
            assert_eq!(
                offers_hybrid, hybrid,
                "a default rustls client of the {provider_name} provider offers {:?}: \
                 update the table of backend() in this test",
                default_offer.groups,
            );
            // The `rustls-tls` feature selects aws-lc-rs, which has X25519MLKEM768.
            assert!(
                hybrid || !cfg!(feature = "rustls-tls"),
                "the rustls-tls feature selects the {provider_name} provider, \
                 which has no X25519MLKEM768"
            );

            let client_hello = local_client_hello(crate::Client::default())
                .await
                .expect("Client::default() sent no ClientHello to a local listener");
            let client_offer =
                offer(&client_hello).expect("cannot read the ClientHello of Client::default()");
            assert_eq!(
                client_offer, default_offer,
                "Client::default() offers other TLS versions or key exchange groups than a \
                 default rustls client of the {provider_name} provider"
            );
            // The groups that a server selects: the classical fallback, and the
            // hybrid group where the provider has it by default.
            assert!(
                client_offer.groups.contains(&NamedGroup::X25519),
                "Client::default() does not offer X25519"
            );
            assert!(
                !hybrid
                    || client_offer.groups.contains(&NamedGroup::X25519MLKEM768)
                        && client_offer
                            .key_shares
                            .contains(&NamedGroup::X25519MLKEM768),
                "Client::default() sends no key share for X25519MLKEM768, which the \
                 {provider_name} provider has"
            );

            // The Cloud test uses the client of `recording_client()`, so it must
            // send the same `ClientHello` as `Client::default()`.
            let attempts = Arc::new(AtomicUsize::new(0));
            let handshakes = Arc::new(Mutex::new(Vec::new()));
            let recording_hello = local_client_hello(recording_client(&attempts, &handshakes))
                .await
                .expect("the client of this test sent no ClientHello to a local listener");
            let shape_of_default = shape(&client_hello);
            assert!(
                shape_of_default.is_some() && shape_of_default == shape(&recording_hello),
                "the client of the Cloud test sends another ClientHello than Client::default()"
            );
        }

        #[test]
        fn client_hello_over_records() {
            let config = || default_config(backend().2).unwrap();
            let records = first_flight(config(), "localhost").unwrap();
            let hello = client_hello(&records).unwrap();
            assert_eq!(hello.len() + 5, records.len());

            let mut small = config();
            small.max_fragment_size = Some(64);
            let split = first_flight(small, "localhost").unwrap();
            let split_hello = client_hello(&split).unwrap();
            assert!(split.len() > split_hello.len() + 5, "one record only");
            assert!(client_hello(&split[..split.len() - 1]).is_none());
            assert_ne!(split_hello, hello);
            assert_eq!(shape(&split_hello), shape(&hello));
            assert!(shape(&hello).is_some());

            let offer = offer(&hello).unwrap();
            assert!(offer.versions.contains(&ProtocolVersion::TLSv1_3));
            assert!(!offer.key_shares.is_empty() && offer.groups.len() > offer.key_shares.len());
            assert!(
                offer
                    .key_shares
                    .iter()
                    .all(|group| offer.groups.contains(group))
            );

            // Another setting gives another shape.
            let mut no_sni = config();
            no_sni.enable_sni = false;
            let no_sni = client_hello(&first_flight(no_sni, "localhost").unwrap()).unwrap();
            assert_ne!(shape(&no_sni), shape(&hello));
            let mut alpn = config();
            alpn.alpn_protocols = vec![b"http/1.1".to_vec()];
            let alpn = client_hello(&first_flight(alpn, "localhost").unwrap()).unwrap();
            assert_ne!(shape(&alpn), shape(&hello));

            // A record that is not a handshake record.
            let mut alert = records.clone();
            alert[0] = 21;
            assert!(client_hello(&alert).is_none());
        }

        fn version_name(version: Option<ProtocolVersion>) -> String {
            match version {
                Some(ProtocolVersion::TLSv1_3) => "TLSv1.3".to_owned(),
                Some(ProtocolVersion::TLSv1_2) => "TLSv1.2".to_owned(),
                Some(other) => format!("{other:?}"),
                None => "none".to_owned(),
            }
        }

        #[tokio::test]
        async fn cloud_tls13_key_exchange_group() {
            match std::env::var("CLICKHOUSE_TEST_ENVIRONMENT").as_deref() {
                Ok("cloud") => {}
                Ok("local") | Err(VarError::NotPresent) => {
                    eprintln!("Skipping test as it is not Cloud only");
                    return;
                }
                Ok(env) => panic!("Unknown CLICKHOUSE_TEST_ENVIRONMENT: {env}"),
                Err(VarError::NotUnicode(_)) => {
                    panic!("CLICKHOUSE_TEST_ENVIRONMENT must be a valid UTF-8 string")
                }
            }
            let env = |name: &str| {
                std::env::var(name)
                    .unwrap_or_else(|_| panic!("{name} environment variable is not set"))
            };
            let host = env("CLICKHOUSE_CLOUD_HOST");
            let password = env("CLICKHOUSE_CLOUD_PASSWORD");
            let cloud = cloud_location(&host);

            let (provider_name, hybrid, provider) = backend();
            let hybrid_support = if hybrid {
                "yes".to_owned()
            } else {
                format!("no:{provider_name}-provider-without-X25519MLKEM768")
            };
            let default_offer = default_offer(provider);

            let attempts = Arc::new(AtomicUsize::new(0));
            let handshakes = Arc::new(Mutex::new(Vec::new()));
            let client = recording_client(&attempts, &handshakes)
                .with_url(format!("https://{host}:8443"))
                .with_user("default")
                .with_password(password.as_str());
            let result =
                tokio::time::timeout(QUERY_TIMEOUT, client.query("SELECT 1").fetch_one::<u8>())
                    .await;

            // Log the handshakes before the query result: a query can fail
            // after a complete handshake.
            let handshakes = handshakes.lock().unwrap().clone();
            for (version, group, _) in &handshakes {
                let group = group.map_or_else(|| "unknown".to_owned(), |g| format!("{g:?}"));
                println!(
                    "PQ-TLS protocol=https tls={} group={group} \
                     hybrid_support={hybrid_support} stack=rustls 0.23 {provider_name} \
                     cloud={cloud} strict={}",
                    version_name(*version),
                    u8::from(hybrid),
                );
            }

            let Ok(result) = result else {
                panic!("no response to SELECT 1 in {QUERY_TIMEOUT:?} (cloud={cloud})");
            };
            match result {
                Ok(value) => assert_eq!(value, 1),
                // The server sent the response over the connection, so its
                // handshake is complete (the checks below require TLS 1.3).
                // This test does not check the credentials.
                Err(crate::error::Error::BadResponse(response)) => {
                    let code = response_code(&response);
                    eprintln!("The server answered SELECT 1 with error code {code}");
                }
                Err(err) => panic!(
                    "the query failed (cloud={cloud}): {}",
                    error_text(&err, &host, &password)
                ),
            }
            let attempts = attempts.load(Ordering::SeqCst);
            assert_eq!(
                attempts, 1,
                "SELECT 1 made {attempts} connection attempts, not 1"
            );
            assert_eq!(
                handshakes.len(),
                1,
                "SELECT 1 made {} TLS handshakes, not 1",
                handshakes.len()
            );

            for (version, group, kind) in handshakes {
                assert_eq!(
                    version,
                    Some(ProtocolVersion::TLSv1_3),
                    "TLS 1.3 is required, the handshake used {}",
                    version_name(version),
                );
                let group = group.expect("the TLS 1.3 handshake gave no key exchange group");
                if hybrid {
                    assert!(
                        HYBRID_GROUPS.contains(&group) && default_offer.groups.contains(&group),
                        "the handshake used {group:?}, not a hybrid post-quantum group \
                         (cloud={cloud}); the test client_hello_of_client_default checks \
                         what the client offers"
                    );
                    continue;
                }
                // A provider without hybrid support: a classical group that a
                // server can select from the default offer.
                let retry = kind == Some(HandshakeKind::FullWithHelloRetryRequest);
                let selectable = if retry {
                    &default_offer.groups
                } else {
                    &default_offer.key_shares
                };
                assert!(
                    !HYBRID_GROUPS.contains(&group) && selectable.contains(&group),
                    "the handshake used {group:?}{}; a default rustls client of the \
                     {provider_name} provider sends key shares for {:?} and supports {:?}",
                    if retry {
                        " after a HelloRetryRequest"
                    } else {
                        ""
                    },
                    default_offer.key_shares,
                    default_offer.groups,
                );
            }
        }
    }
}
