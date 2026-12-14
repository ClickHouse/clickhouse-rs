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

    HyperClient::builder(TokioExecutor::new())
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .build(connector)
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

/// A Cloud test of the TLS handshake of the rustls connector. It runs only with
/// `CLICKHOUSE_TEST_ENVIRONMENT=cloud`.
///
/// The test sends a query through the connector of `default()` and records the
/// TLS version and the key exchange group of each connection. It requires TLS
/// 1.3. It accepts the hybrid post-quantum group `X25519MLKEM768` and a
/// classical group such as `X25519`, because the server selects the group.
/// With `CH_EXPECT_HYBRID_KEX=1`, it requires `X25519MLKEM768` if the crypto
/// provider has that group (the `ring` provider does not have it).
#[cfg(test)]
#[cfg(not(feature = "native-tls"))]
#[cfg(any(feature = "rustls-tls-aws-lc", feature = "rustls-tls-ring"))]
mod tests {
    use super::*;
    use hyper::Uri;
    use hyper_rustls::{HttpsConnector, MaybeHttpsStream};
    use rustls::{NamedGroup, ProtocolVersion, crypto::CryptoProvider};
    use std::{
        error::Error as StdError,
        future::Future,
        pin::Pin,
        sync::{Arc, Mutex},
        task::{Context, Poll},
    };
    use tower_service::Service;

    type Handshake = (Option<ProtocolVersion>, Option<NamedGroup>);

    /// Wraps the connector and records the TLS parameters of each connection.
    #[derive(Clone)]
    struct RecordHandshakes {
        inner: HttpsConnector<HttpConnector>,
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
            let connecting = self.inner.call(uri);
            let handshakes = Arc::clone(&self.handshakes);
            Box::pin(async move {
                let stream = connecting.await?;
                let handshake = match &stream {
                    MaybeHttpsStream::Https(tls) => {
                        let (_, conn) = tls.inner().get_ref();
                        let group = conn.negotiated_key_exchange_group().map(|g| g.name());
                        (conn.protocol_version(), group)
                    }
                    MaybeHttpsStream::Http(_) => (None, None),
                };
                handshakes.lock().unwrap().push(handshake);
                Ok(stream)
            })
        }
    }

    // The crypto provider that `default()` gives to `prepare_hyper_rustls_connector()`.
    #[cfg(feature = "rustls-tls-aws-lc")]
    fn client_provider() -> (CryptoProvider, &'static str) {
        (rustls::crypto::aws_lc_rs::default_provider(), "aws-lc-rs")
    }

    #[allow(deprecated)]
    #[cfg(not(feature = "rustls-tls-aws-lc"))]
    fn client_provider() -> (CryptoProvider, &'static str) {
        (rustls::crypto::ring::default_provider(), "ring")
    }

    /// `<provider>/<region>` of a host name `<id>.<region>.<provider>.clickhouse.cloud`.
    fn cloud_location(host: &str) -> String {
        let labels: Vec<&str> = host.split('.').collect();
        match labels.as_slice() {
            [_, .., region, provider, "clickhouse", "cloud"] => format!("{provider}/{region}"),
            _ => "unknown".to_owned(),
        }
    }

    /// The error and its sources, with the host name removed.
    fn redacted(err: &(dyn StdError + 'static), host: &str) -> String {
        let mut text = err.to_string();
        let mut source = err.source();
        while let Some(cause) = source {
            text.push_str(": ");
            text.push_str(&cause.to_string());
            source = cause.source();
        }
        text.replace(host, "<host>")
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
        if std::env::var("CLICKHOUSE_TEST_ENVIRONMENT").as_deref() != Ok("cloud") {
            eprintln!("Skipping test as it is not Cloud only");
            return;
        }
        let env = |name: &str| {
            std::env::var(name).unwrap_or_else(|_| panic!("{name} environment variable is not set"))
        };
        let host = env("CLICKHOUSE_CLOUD_HOST");
        let password = env("CLICKHOUSE_CLOUD_PASSWORD");
        let strict = std::env::var("CH_EXPECT_HYBRID_KEX").as_deref() == Ok("1");

        let (provider, provider_name) = client_provider();
        let hybrid = provider
            .kx_groups
            .iter()
            .any(|group| group.name() == NamedGroup::X25519MLKEM768);
        let hybrid_support = if hybrid {
            "yes".to_owned()
        } else {
            format!("no:{provider_name}-provider-without-X25519MLKEM768")
        };

        // The same connector as in `default()`.
        let mut connector = HttpConnector::new();
        connector.set_keepalive(Some(TCP_KEEPALIVE));
        connector.enforce_http(false);
        let handshakes = Arc::new(Mutex::new(Vec::new()));
        let connector = RecordHandshakes {
            inner: prepare_hyper_rustls_connector(connector, provider),
            handshakes: Arc::clone(&handshakes),
        };
        let http_client = HyperClient::builder(TokioExecutor::new())
            .pool_idle_timeout(POOL_IDLE_TIMEOUT)
            .build::<_, RequestBody>(connector);

        let client = crate::Client::with_http_client(http_client)
            .with_url(format!("https://{host}:8443"))
            .with_user("default")
            .with_password(password);
        let value = client
            .query("SELECT 1")
            .fetch_one::<u8>()
            .await
            .unwrap_or_else(|err| panic!("the query failed: {}", redacted(&err, &host)));
        assert_eq!(value, 1);

        let handshakes = handshakes.lock().unwrap().clone();
        assert!(!handshakes.is_empty(), "the query used no new connection");

        let cloud = cloud_location(&host);
        for (version, group) in handshakes {
            let tls = version_name(version);
            let group_name = group.map_or_else(|| "unknown".to_owned(), |g| format!("{g:?}"));
            println!(
                "PQ-TLS protocol=https tls={tls} group={group_name} \
                 hybrid_support={hybrid_support} stack=rustls 0.23 {provider_name} \
                 cloud={cloud} strict={}",
                u8::from(strict),
            );

            assert_eq!(
                version,
                Some(ProtocolVersion::TLSv1_3),
                "TLS 1.3 is required, the handshake used {tls}"
            );
            if strict && hybrid {
                assert_eq!(
                    group,
                    Some(NamedGroup::X25519MLKEM768),
                    "CH_EXPECT_HYBRID_KEX=1: the handshake used {group_name}, not X25519MLKEM768"
                );
            } else if strict {
                println!("PQ-TLS strict check skipped: hybrid_support={hybrid_support}");
            }
        }
    }
}
