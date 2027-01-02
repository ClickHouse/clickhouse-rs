//! Responses that end early, but with a correct end of the HTTP message.
//! These tests use a local listener and do not need a ClickHouse server.

use clickhouse::{Client, Compression, error::Error};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const ROWS: u64 = 3;

/// The names and types header of `RowBinaryWithNamesAndTypes`.
const RBWNAT_HEADER: &[u8] = b"\x01\x06number\x06UInt64";

/// The start of a `Native` block: 1 column, 3 rows, the column name and the column type.
const NATIVE_HEADER: &[u8] = b"\x01\x03\x06number\x06UInt64";

fn body(header: &[u8]) -> Vec<u8> {
    let mut body = header.to_vec();
    for number in 0..ROWS {
        body.extend_from_slice(&number.to_le_bytes());
    }
    body
}

/// Returns a client for a listener that answers one request with `body`.
async fn client_for(body: &[u8]) -> Client {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());

    let mut response = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    response.extend_from_slice(body);

    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = [0; 4096];
        let _ = stream.read(&mut buf).await.unwrap();
        stream.write_all(&response).await.unwrap();
        stream.shutdown().await.unwrap();
        // Read the rest of the request, so that the close does not reset the connection.
        while matches!(stream.read(&mut buf).await, Ok(n) if n > 0) {}
    });

    Client::default()
        .with_url(url)
        .with_compression(Compression::None)
}

/// Returns the number of rows before the end of the response, and the error, if any.
async fn fetch(client: Client) -> (u64, Option<Error>) {
    let mut cursor = client.query("SELECT 1").fetch::<u64>().unwrap();
    let mut rows = 0;
    loop {
        match cursor.next().await {
            Ok(Some(number)) => {
                assert_eq!(number, rows);
                rows += 1;
            }
            Ok(None) => return (rows, None),
            Err(err) => return (rows, Some(err)),
        }
    }
}

#[tokio::test]
async fn fetch_with_validation() {
    let body = body(RBWNAT_HEADER);

    for len in RBWNAT_HEADER.len()..=body.len() {
        let (rows, err) = fetch(client_for(&body[..len]).await).await;
        let data_len = len - RBWNAT_HEADER.len();

        assert_eq!(rows, data_len as u64 / 8, "length: {len}");
        if data_len.is_multiple_of(8) {
            assert!(err.is_none(), "length: {len}, error: {err:?}");
        } else {
            assert!(
                matches!(err, Some(Error::IncompleteResponse)),
                "length: {len}, error: {err:?}"
            );
        }
    }
}

// Without validation, a cut response and a schema mismatch look the same.
#[tokio::test]
async fn fetch_without_validation() {
    let body = body(&[]);
    let client = client_for(&body[..body.len() - 4]).await;

    let (rows, err) = fetch(client.with_validation(false)).await;

    assert_eq!(rows, ROWS - 1);
    assert!(matches!(err, Some(Error::NotEnoughData)), "error: {err:?}");
}

#[tokio::test]
async fn fetch_native() {
    let body = body(NATIVE_HEADER);

    for len in 1..body.len() {
        let client = client_for(&body[..len]).await;
        let mut cursor = client.query("SELECT 1").fetch_native().unwrap();

        let err = cursor.next().await.err();
        assert!(
            matches!(err, Some(Error::IncompleteResponse)),
            "length: {len}, error: {err:?}"
        );
    }

    let client = client_for(&body).await;
    let mut cursor = client.query("SELECT 1").fetch_native().unwrap();
    assert!(cursor.next().await.unwrap().is_some());
    assert!(cursor.next().await.unwrap().is_none());
}
