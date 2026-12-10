use clickhouse::{Client, Compression};

#[tokio::test]
async fn wait_end_of_query() {
    let client = prepare_database!();
    let scenarios = vec![
        // wait_end_of_query=?, expected_rows
        (false, 3), // server returns some rows before throwing an error
        (true, 0),  // server throws an error immediately
    ];
    for (wait_end_of_query, expected_rows) in scenarios {
        let result = max_execution_time(client.clone(), wait_end_of_query).await;
        assert_eq!(
            result, expected_rows,
            "wait_end_of_query: {wait_end_of_query}, expected_rows: {expected_rows}"
        );
    }
}

async fn max_execution_time(mut client: Client, wait_end_of_query: bool) -> u8 {
    if wait_end_of_query {
        client = client.with_setting("wait_end_of_query", "1")
    }

    // TODO: check different `timeout_overflow_mode`
    let mut cursor = client
        .with_compression(Compression::None)
        // fails on the 4th row
        .with_setting("max_execution_time", "0.1")
        // force streaming one row in a chunk
        .with_setting("max_block_size", "1")
        .query("SELECT sleepEachRow(0.03) AS s FROM system.numbers LIMIT 5")
        .fetch::<u8>()
        .unwrap();

    let mut i = 0;
    let err = loop {
        match cursor.next().await {
            Ok(Some(_)) => i += 1,
            Ok(None) => panic!("DB exception hasn't been found"),
            Err(err) => break err,
        }
    };

    let err_s = err.to_string();
    assert!(
        err_s.contains("TIMEOUT_EXCEEDED"),
        "expected TIMEOUT_EXCEEDED in error string, got {err_s:?}; original: {err:?}"
    );

    i
}

#[cfg(feature = "lz4")]
#[tokio::test]
async fn deferred_lz4() {
    let client = prepare_database!().with_compression(Compression::Lz4);

    // With compression, the server keeps a short result in its buffers, and an error in it comes
    // as the response status. So the query fails at a fixed row, after 45 blocks of data, and the
    // settings stop the server from holding those blocks back. Parallel formatting would keep up
    // to `max_threads` blocks (by default, one per core) and drop them at the error.
    let mut cursor = client
        .with_setting("max_block_size", "65536")
        .with_setting("http_response_buffer_size", "0")
        .with_setting("output_format_parallel_formatting", "0")
        .query("SELECT toUInt32(throwIf(number = 3000000) + number) FROM numbers(10000000)")
        .fetch::<u32>()
        .unwrap();

    let mut i = 0;

    let err = loop {
        match cursor.next().await {
            Ok(Some(no)) => {
                assert_eq!(no, i);
                i += 1;
            }
            Ok(None) => panic!("DB exception hasn't been found"),
            Err(err) => break err,
        }
    };

    assert_ne!(i, 0); // we're interested only in errors during processing

    let err_s = err.to_string();
    assert!(
        err_s.contains("FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"),
        "expected FUNCTION_THROW_IF_VALUE_IS_NON_ZERO in error string, got {err_s:?}; original: {err:?}"
    );
}

#[tokio::test]
async fn data_resembling_old_exception() {
    let client = prepare_database!();

    // Ends the response with text a pre-25.11 server would have written for an error.
    let text = "Code: 202. DB::Exception: Too many simultaneous queries. \
                (TOO_MANY_SIMULTANEOUS_QUERIES) (version 24.10.1.2812 (official build))\n";
    let fetched = client
        .query("SELECT ?")
        .bind(text)
        .fetch_one::<String>()
        .await
        .unwrap();
    assert_eq!(fetched, text);
}
