use crate::{SimpleRow, create_simple_table, fetch_rows};
use bytes::{Buf, Bytes};
use clickhouse::error::Error;
use clickhouse::insert_formatted::{BufInsertFormatted, InsertFormatted};
use clickhouse::sql::Identifier;
use clickhouse::{Client, Compression};
use clickhouse_macros::Row;
use serde::Deserialize;
use std::cmp;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

/// First 1000 records of the [NYC taxi dataset] in `TabSeparated` format.
///
/// [NYC taxi dataset]: https://clickhouse.com/docs/getting-started/example-datasets/nyc-taxi#create-the-table-trips
const TAXI_DATA_TSV: &[u8] = include_bytes!("fixtures/nyc-taxi_trips_0_head_1000.tsv");

#[tokio::test]
async fn empty_insert() {
    let table_name = "insert_empty";
    let query_id = uuid::Uuid::new_v4().to_string();

    let client = prepare_database!();
    create_simple_table(&client, table_name).await;

    let insert = client
        .insert_formatted_with(format!("INSERT INTO {table_name} FORMAT TabSeparated"))
        .with_setting("query_id", query_id);
    insert.end().await.unwrap();

    let rows = fetch_rows::<SimpleRow>(&client, table_name).await;
    assert!(rows.is_empty())
}

#[tokio::test]
async fn insert() {
    let client = prepare_database!()
        // Separate test for compression
        .with_compression(Compression::None);

    create_table(&client).await;

    let bytes = Bytes::from_static(TAXI_DATA_TSV);

    let mut insert =
        client.insert_formatted_with("INSERT INTO nyc_taxi_trips_small FORMAT TabSeparated");

    insert.send(bytes).await.unwrap();

    insert.end().await.unwrap();

    verify_insert(&client).await;
}

#[tokio::test]
async fn insert_small_chunks() {
    let client = prepare_database!()
        // Separate test for compression
        .with_compression(Compression::None);

    create_table(&client).await;

    let mut bytes = Bytes::from_static(TAXI_DATA_TSV);

    let mut insert =
        client.insert_formatted_with("INSERT INTO nyc_taxi_trips_small FORMAT TabSeparated");

    while !bytes.is_empty() {
        let chunk = bytes.split_to(cmp::min(16, bytes.len()));
        insert.send(chunk).await.unwrap();
    }

    insert.end().await.unwrap();

    verify_insert(&client).await;
}

#[tokio::test]
#[cfg(feature = "lz4")]
async fn insert_compressed_lz4() {
    use clickhouse::insert_formatted::CompressedData;

    let client = prepare_database!()
        // `test-util` turns compression off
        .with_compression(Compression::Lz4);

    create_table(&client).await;

    let data = CompressedData::new(TAXI_DATA_TSV, Compression::Lz4).unwrap();

    let mut insert =
        client.insert_formatted_with("INSERT INTO nyc_taxi_trips_small FORMAT TabSeparated");

    insert.send_compressed(data).await.unwrap();

    insert.end().await.unwrap();

    verify_insert(&client).await;
}

#[tokio::test]
#[cfg(feature = "zstd")]
async fn insert_compressed_zstd() {
    use clickhouse::insert_formatted::CompressedData;

    let client = prepare_database!()
        // `test-util` turns compression off
        .with_compression(Compression::zstd());

    create_table(&client).await;

    let data = CompressedData::new(TAXI_DATA_TSV, Compression::zstd()).unwrap();

    let mut insert =
        client.insert_formatted_with("INSERT INTO nyc_taxi_trips_small FORMAT TabSeparated");

    insert.send_compressed(data).await.unwrap();

    insert.end().await.unwrap();

    verify_insert(&client).await;
}

#[tokio::test]
#[cfg(feature = "lz4")]
async fn insert_compressed_empty_chunk_lz4() {
    let client = prepare_database!().with_compression(Compression::Lz4);
    check_compressed_empty_chunk(client).await;
}

#[tokio::test]
#[cfg(feature = "zstd")]
async fn insert_compressed_empty_chunk_zstd() {
    let client = prepare_database!().with_compression(Compression::zstd());
    check_compressed_empty_chunk(client).await;
}

#[cfg(any(feature = "lz4", feature = "zstd"))]
async fn check_compressed_empty_chunk(client: Client) {
    let table_name = "insert_compressed_empty_chunk";
    create_simple_table(&client, table_name).await;

    let mut insert =
        client.insert_formatted_with(format!("INSERT INTO {table_name} FORMAT TabSeparated"));

    insert.send(Bytes::new()).await.unwrap();
    insert.send(Bytes::from_static(b"1\tfoo\n")).await.unwrap();
    insert.send(Bytes::new()).await.unwrap();

    insert.end().await.unwrap();

    let rows = fetch_rows::<SimpleRow>(&client, table_name).await;
    assert_eq!(rows, [SimpleRow::new(1, "foo")]);
}

#[tokio::test]
#[cfg(feature = "lz4")]
async fn insert_compressed_large_chunk_lz4() {
    let client = prepare_database!().with_compression(Compression::Lz4);
    check_compressed_large_chunk(client).await;
}

#[tokio::test]
#[cfg(feature = "zstd")]
async fn insert_compressed_large_chunk_zstd() {
    let client = prepare_database!().with_compression(Compression::zstd());
    check_compressed_large_chunk(client).await;
}

/// Sends a chunk that is compressed into several frames, with a value that crosses a frame boundary.
#[cfg(any(feature = "lz4", feature = "zstd"))]
async fn check_compressed_large_chunk(client: Client) {
    let table_name = "insert_compressed_large_chunk";
    create_simple_table(&client, table_name).await;

    let data: String = (0..3 * 1024 * 1024)
        .map(|i| char::from(b'a' + (i % 26) as u8))
        .collect();

    let mut insert =
        client.insert_formatted_with(format!("INSERT INTO {table_name} FORMAT TabSeparated"));

    insert
        .send(Bytes::from(format!("1\t{data}\n")))
        .await
        .unwrap();

    insert.end().await.unwrap();

    let rows = fetch_rows::<SimpleRow>(&client, table_name).await;
    assert!(rows == [SimpleRow::new(1, &data)]);
}

#[tokio::test]
async fn insert_send_timeout() {
    // Simulate a timeout by attempting to send a request to a server
    // that's listening but not answering.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();

    let client = Client::default().with_url(format!("http://{local_addr}"));

    let bytes = Bytes::from_static(TAXI_DATA_TSV);

    let send_timeout = Duration::from_millis(100);

    let mut insert = client
        .insert_formatted_with("INSERT INTO nyc_taxi_trips_small FORMAT TabSeparated")
        .with_timeouts(Some(send_timeout), None);

    for _ in 0..1024 {
        // First send actually initiates the request,
        // then it might take a few more sends to fill up the TCP send window.
        if let Err(e) = insert.send(bytes.clone()).await {
            assert!(
                matches!(e, Error::TimedOut),
                "expected `Error::TimedOut`, got {e:?}"
            );
            return;
        }
    }

    unreachable!("BUG: `send_timeout` should have triggered by now!");
}

#[tokio::test]
async fn insert_end_timeout() {
    // Simulate a timeout by attempting to send a request to a server
    // that's listening but not answering.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let local_addr = listener.local_addr().unwrap();

    let client = Client::default().with_url(format!("http://{local_addr}"));

    let bytes = Bytes::from_static(TAXI_DATA_TSV);

    let end_timeout = Duration::from_millis(100);

    let mut insert = client
        .insert_formatted_with("INSERT INTO nyc_taxi_trips_small FORMAT TabSeparated")
        .with_timeouts(None, Some(end_timeout));

    // First send actually initiates the request.
    if let Err(e) = insert.send(bytes.clone()).await {
        assert!(
            matches!(e, Error::TimedOut),
            "expected `Err(TimedOut)`, got {e:?}"
        );
    }

    let res = insert.end().await;

    assert!(
        matches!(res, Err(Error::TimedOut)),
        "expected `Err(TimedOut)`, got {res:?}"
    );
}

#[tokio::test]
async fn insert_buffered() {
    let client = prepare_database!();

    create_table(&client).await;

    let mut data = TAXI_DATA_TSV;
    let capacity = 8192;

    let mut insert = client
        .insert_formatted_with("INSERT INTO nyc_taxi_trips_small FORMAT TabSeparated")
        .buffered_with_capacity(capacity);

    // Cycle different read sizes in an attempt to break the buffer
    let read_sizes = [1, 10, 100, 1000, 1024, capacity];

    while !data.is_empty() {
        for size in read_sizes {
            if data.is_empty() {
                break;
            }

            let written = insert
                .write(&data[..cmp::min(size, data.len())])
                .await
                .unwrap();
            assert_ne!(written, 0);
            data = &data[written..];
        }
    }

    insert.end().await.unwrap();

    verify_insert(&client).await;
}

#[tokio::test]
async fn insert_buffered_zero_capacity() {
    let client = prepare_database!();

    create_table(&client).await;

    let mut data = TAXI_DATA_TSV;

    let mut insert = client
        .insert_formatted_with("INSERT INTO nyc_taxi_trips_small FORMAT TabSeparated")
        .buffered_with_capacity(0);

    // Cycle different read sizes in an attempt to break the buffer
    let read_sizes = [1, 10, 100, 1000, 1024];

    while !data.is_empty() {
        for size in read_sizes {
            if data.is_empty() {
                break;
            }

            let written = insert
                .write(&data[..cmp::min(size, data.len())])
                .await
                .unwrap();
            assert_ne!(written, 0);
            data = &data[written..];
        }
    }

    insert.end().await.unwrap();

    verify_insert(&client).await;
}

#[tokio::test]
async fn insert_write_buffered() {
    let client = prepare_database!();

    create_table(&client).await;

    let mut data = TAXI_DATA_TSV;

    let capacity = 8192;

    let mut insert = client
        .insert_formatted_with("INSERT INTO nyc_taxi_trips_small FORMAT TabSeparated")
        .buffered_with_capacity(capacity);

    // Cycle different read sizes in an attempt to break the buffer
    let read_sizes = [1, 10, 100, 1000, 1024, capacity];

    while !data.is_empty() {
        for size in read_sizes {
            if data.is_empty() {
                break;
            }

            let write_len = cmp::min(size, data.len());

            insert.write_buffered(&data[..write_len]);

            data = &data[write_len..];
        }

        insert.flush().await.unwrap();
    }

    insert.end().await.unwrap();

    verify_insert(&client).await;
}

#[tokio::test]
async fn insert_buffered_async_write() {
    let client = prepare_database!();

    create_table(&client).await;

    let mut data = TAXI_DATA_TSV;
    let capacity = 8192;

    let mut insert = client
        .insert_formatted_with("INSERT INTO nyc_taxi_trips_small FORMAT TabSeparated")
        .buffered_with_capacity(capacity);

    // Cycle different read sizes in an attempt to break the buffer
    let read_sizes = [1, 10, 100, 1000, 1024, capacity];

    while !data.is_empty() {
        for size in read_sizes {
            if data.is_empty() {
                break;
            }

            insert
                .write_buf(&mut Buf::take(&mut data, size))
                .await
                .unwrap();
        }
    }

    AsyncWriteExt::flush(&mut insert).await.unwrap();
    AsyncWriteExt::shutdown(&mut insert).await.unwrap();

    verify_insert(&client).await;
}

#[tokio::test]
async fn insert_with_role() {
    let table_name = "insert_with_role";
    let db_name = test_database_name!();

    let admin_client = crate::_priv::prepare_database(&db_name).await;
    create_simple_table(&admin_client, table_name).await;

    let (user_client, role) = crate::create_user_and_role(&admin_client, &db_name).await;

    admin_client
        .query("GRANT INSERT ON ?.? TO ?")
        .bind(Identifier(&db_name))
        .bind(Identifier(table_name))
        .bind(Identifier(&role))
        .execute()
        .await
        .unwrap();

    let sql = format!("INSERT INTO {table_name} FORMAT TabSeparated");
    let insert_row = async |mut insert: InsertFormatted, id: u64| {
        insert.send(Bytes::from(format!("{id}\tfoo\n"))).await?;
        insert.end().await
    };

    // We haven't set the role yet
    insert_row(user_client.insert_formatted_with(&sql), 1)
        .await
        .expect_err("user should not be able to insert without the role");

    insert_row(
        user_client
            .clone()
            .with_roles([&role])
            .insert_formatted_with(&sql),
        2,
    )
    .await
    .expect("user should be able to insert with the role set on the client");

    insert_row(
        user_client.insert_formatted_with(&sql).with_roles([&role]),
        3,
    )
    .await
    .expect("user should be able to insert with the role set on the insert");

    // `with_default_roles` should clear the role
    insert_row(
        user_client
            .clone()
            .with_roles([&role])
            .insert_formatted_with(&sql)
            .with_default_roles(),
        4,
    )
    .await
    .expect_err("user should not be able to insert with the default roles");

    let rows = fetch_rows::<SimpleRow>(&admin_client, table_name).await;
    let mut ids = rows.iter().map(|row| row.id).collect::<Vec<_>>();
    // The two inserts make two parts, so the read order is not fixed.
    ids.sort_unstable();
    assert_eq!(ids, [2, 3]);
}

/// The size of the data that [`start_early_error_insert()`] sends.
const EARLY_ERROR_DATA_SIZE: usize = 512 * 1024;

/// Starts an `INSERT` that ClickHouse rejects before it reads the whole body (#616).
///
/// After an error, ClickHouse reads the rest of the body only to keep the connection open.
/// With `Connection: close`, it sends the exception at once and closes the connection.
async fn start_early_error_insert(client: &Client) -> BufInsertFormatted {
    // To parse the query, ClickHouse reads up to `max_query_size` bytes (256 KiB by default)
    // of the query and the body. Only then does it find that the table does not exist.
    // The setting makes sure that the data is larger, also if the server has another default.
    let mut insert = client
        .clone()
        .with_header("Connection", "close")
        .insert_formatted_with("INSERT INTO missing_table FORMAT CSV")
        .with_setting("max_query_size", (EARLY_ERROR_DATA_SIZE / 2).to_string());

    insert
        .send(Bytes::from(vec![b'1'; EARLY_ERROR_DATA_SIZE]))
        .await
        .unwrap();

    insert.buffered()
}

/// Writes small pieces of data until a write fails, and returns that error.
///
/// The writes only fill the buffer, so the client sends nothing when the server closes
/// the connection: when a send fails, hyper can return the write error instead of the reply.
/// A write fails when the client sees the end of the request, also if the reply is slow.
async fn write_until_error(insert: &mut BufInsertFormatted) -> Error {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);

    while tokio::time::Instant::now() < deadline {
        if let Err(err) = insert.write(b"1\n").await {
            return err;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    panic!("no write failed in 30 s");
}

fn assert_unknown_table(err: Error) {
    match err {
        Error::BadResponse(msg) => assert!(msg.contains("UNKNOWN_TABLE"), "{msg}"),
        other => panic!("expected the server exception, got {other:?}"),
    }
}

// https://github.com/ClickHouse/clickhouse-rs/issues/616
// After an early reply, a buffered write returns the server exception, also if the buffer
// has room. Then `end()` also fails.
#[tokio::test]
async fn insert_buffered_early_server_error() {
    let client = prepare_database!();
    let mut insert = start_early_error_insert(&client).await;

    assert_unknown_table(write_until_error(&mut insert).await);
    assert!(insert.end().await.is_err());
}

// The span of the insert records the byte counts also when the server replies early.
#[tokio::test]
async fn insert_buffered_early_server_error_records_bytes() {
    let encoded_bytes = EncodedBytes::default();
    let _guard = tracing_subscriber::registry()
        .with(encoded_bytes.clone())
        .set_default();
    // While only one dispatcher exists, `tracing` takes the interest of a callsite from the
    // default dispatcher of the thread that uses the callsite first, which can be another test.
    // Then the span of this insert is disabled. With a second dispatcher, it asks all of them.
    let _second_dispatch = tracing::Dispatch::new(tracing_subscriber::registry());

    let client = prepare_database!();
    let mut insert = start_early_error_insert(&client).await;

    assert_unknown_table(write_until_error(&mut insert).await);
    assert_eq!(
        *encoded_bytes.0.lock().unwrap(),
        Some(EARLY_ERROR_DATA_SIZE as u64)
    );
}

/// Keeps the last value of `clickhouse.request.encoded_bytes` that a span records.
#[derive(Clone, Default)]
struct EncodedBytes(Arc<Mutex<Option<u64>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for EncodedBytes {
    fn on_record(
        &self,
        _span: &tracing::span::Id,
        values: &tracing::span::Record<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        values.record(&mut &*self);
    }
}

impl tracing::field::Visit for &EncodedBytes {
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        if field.name() == "clickhouse.request.encoded_bytes" {
            *self.0.lock().unwrap() = Some(value);
        }
    }

    fn record_debug(&mut self, _field: &tracing::field::Field, _value: &dyn std::fmt::Debug) {}
}

async fn create_table(client: &Client) {
    client
        .query(
            r#"
            CREATE TABLE IF NOT EXISTS nyc_taxi_trips_small (
                trip_id             UInt32,
                pickup_datetime     DateTime,
                dropoff_datetime    DateTime,
                pickup_longitude    Nullable(Float64),
                pickup_latitude     Nullable(Float64),
                dropoff_longitude   Nullable(Float64),
                dropoff_latitude    Nullable(Float64),
                passenger_count     UInt8,
                trip_distance       Float32,
                fare_amount         Float32,
                extra               Float32,
                tip_amount          Float32,
                tolls_amount        Float32,
                total_amount        Float32,
                payment_type        Enum('CSH' = 1, 'CRE' = 2, 'NOC' = 3, 'DIS' = 4, 'UNK' = 5),
                pickup_ntaname      LowCardinality(String),
                dropoff_ntaname     LowCardinality(String)
            )
            ENGINE = MergeTree
            PRIMARY KEY (pickup_datetime, dropoff_datetime)
            "#,
        )
        .execute()
        .await
        .unwrap();
}

async fn verify_insert(client: &Client) {
    #[derive(Row, Deserialize)]
    struct Results {
        min_trip_id: u32,
        max_trip_id: u32,
        median_trip_distance: f64,
        count: u64,
    }

    let results = client
        .query(
            "SELECT \
                min(trip_id) min_trip_id, \
                max(trip_id) max_trip_id, \
                median(trip_distance) median_trip_distance,\
                count(*) count \
            FROM nyc_taxi_trips_small",
        )
        .fetch_one::<Results>()
        .await
        .unwrap();

    assert_eq!(results.min_trip_id, 1199999902);
    assert_eq!(results.max_trip_id, 1200019742);
    assert_eq!(results.median_trip_distance, 1.7999999523162842);
    assert_eq!(results.count, 1000);
}
