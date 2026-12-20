use std::time::Duration;

use tokio::{
    sync::mpsc,
    task::JoinSet,
    time::{sleep, timeout},
};
use two_dis::{
    SLOW_CYCLE,
    actors::{ActorsMessage, Request, Server, ServerMessage, run_server},
    protocal::{Resp, parse_buffer_to_resp, string_array},
    storage::Storage,
};

fn database() -> mpsc::Sender<ActorsMessage> {
    database_with_values(&[])
}

fn database_with_values(values: &[(&str, &str)]) -> mpsc::Sender<ActorsMessage> {
    let mut storage = Storage::default();
    for &(key, value) in values {
        storage.set(key.into(), value.into()).unwrap();
    }

    let (sender, receiver) = mpsc::channel(32);
    let server = Server::new(storage, receiver, "127.0.0.1".into(), 6379);
    tokio::spawn(run_server(server));
    sender
}

async fn execute(server: &mpsc::Sender<ActorsMessage>, arguments: &[&str]) -> Resp {
    execute_on(server, arguments, false).await
}

async fn execute_on(
    server: &mpsc::Sender<ActorsMessage>,
    arguments: &[&str],
    leader_connection: bool,
) -> Resp {
    let arguments: Vec<String> = arguments
        .iter()
        .map(|argument| (*argument).into())
        .collect();
    let frame = string_array(&arguments);
    let mut index = 0;
    let value = parse_buffer_to_resp(frame.as_bytes(), &mut index).unwrap();
    assert_eq!(index, frame.len());

    let (sender, mut replies) = mpsc::channel(1);
    server
        .send(ActorsMessage::Client(Request {
            value,
            sender,
            bin: frame.into_bytes(),
            is_from_leader_connection: leader_connection,
        }))
        .await
        .expect("server stopped before accepting the request");
    let Some(ServerMessage::Data(response)) = replies.recv().await else {
        panic!("expected a RESP reply");
    };
    response
}

#[tokio::test]
async fn set_returns_ok_and_writes_to_the_database() {
    let server = database();

    assert_eq!(
        execute(&server, &["SET", "name", "two-dis"]).await,
        Resp::SimpleString("+OK\r\n".into())
    );
    assert_eq!(
        execute(&server, &["GET", "name"]).await,
        Resp::SimpleString("+two-dis\r\n".into())
    );
}

#[tokio::test]
async fn get_reads_an_existing_database_value_without_removing_it() {
    let server = database_with_values(&[("name", "two-dis")]);

    assert_eq!(
        execute(&server, &["GET", "name"]).await,
        Resp::SimpleString("+two-dis\r\n".into())
    );
    assert_eq!(
        execute(&server, &["GET", "name"]).await,
        Resp::SimpleString("+two-dis\r\n".into())
    );
}

#[tokio::test]
async fn get_returns_null_for_a_missing_key() {
    let server = database();

    assert_eq!(
        execute(&server, &["GET", "missing"]).await,
        Resp::NullString("$-1\r\n".into())
    );
}

#[tokio::test]
async fn set_then_get_returns_the_latest_value_and_preserves_other_keys() {
    let server = database();

    for arguments in [
        ["SET", "name", "old"],
        ["SET", "other", "untouched"],
        ["SET", "name", "new"],
    ] {
        assert_eq!(
            execute(&server, &arguments).await,
            Resp::SimpleString("+OK\r\n".into())
        );
    }

    assert_eq!(
        execute(&server, &["GET", "name"]).await,
        Resp::SimpleString("+new\r\n".into())
    );
    assert_eq!(
        execute(&server, &["GET", "other"]).await,
        Resp::SimpleString("+untouched\r\n".into())
    );
}

#[tokio::test]
async fn command_names_are_case_insensitive_but_keys_are_case_sensitive() {
    let server = database();

    for set_command in ["set", "SET", "sEt"] {
        assert_eq!(
            execute(&server, &[set_command, "Key", "value"]).await,
            Resp::SimpleString("+OK\r\n".into())
        );
    }

    for get_command in ["get", "GET", "gEt"] {
        assert_eq!(
            execute(&server, &[get_command, "Key"]).await,
            Resp::SimpleString("+value\r\n".into())
        );
    }

    assert_eq!(
        execute(&server, &["GET", "key"]).await,
        Resp::NullString("$-1\r\n".into())
    );
}

#[tokio::test]
async fn roundtrips_empty_unicode_and_whitespace_keys_and_values() {
    let server = database();
    let cases = [
        ("", "empty key", "+empty key\r\n"),
        ("empty value", "", "+\r\n"),
        ("clé 🦀", "héllo 世界", "+héllo 世界\r\n"),
        (" key ", " value ", "+ value \r\n"),
    ];

    for (key, value, _) in cases {
        assert_eq!(
            execute(&server, &["SET", key, value]).await,
            Resp::SimpleString("+OK\r\n".into())
        );
    }

    for (key, _, expected) in cases {
        assert_eq!(
            execute(&server, &["GET", key]).await,
            Resp::SimpleString(expected.into()),
            "key: {key:?}"
        );
    }
}

#[tokio::test]
async fn set_preserves_multiline_and_nul_bytes_in_the_database() {
    let server = database();

    assert_eq!(
        execute(&server, &["SET", "key\r\n\0", "first\r\nsecond\0last"]).await,
        Resp::SimpleString("+OK\r\n".into())
    );
    assert_eq!(
        execute(&server, &["GET", "key\r\n\0"]).await,
        Resp::SimpleString("+first\r\nsecond\0last\r\n".into())
    );
}

#[tokio::test]
async fn invalid_set_argument_counts_return_errors_without_changing_data() {
    let server = database_with_values(&[("key", "original")]);
    let cases: &[&[&str]] = &[
        &["SET"],
        &["SET", "key"],
        &["SET", "key", "replacement", "extra"],
        &["SET", "missing"],
        &["SET", "missing", "value", "extra"],
    ];

    for arguments in cases {
        assert_eq!(
            execute(&server, arguments).await,
            Resp::SimpleError(
                "-(error) ERR wrong number of arguments for 'set' command\r\n".into()
            ),
            "arguments: {arguments:?}"
        );
        assert_eq!(
            execute(&server, &["GET", "key"]).await,
            Resp::SimpleString("+original\r\n".into())
        );
        assert_eq!(
            execute(&server, &["GET", "missing"]).await,
            Resp::NullString("$-1\r\n".into())
        );
    }
}

#[tokio::test]
async fn invalid_get_argument_counts_return_errors_without_changing_data() {
    let server = database_with_values(&[("key", "original")]);
    let cases: &[&[&str]] = &[&["GET"], &["GET", "key", "extra"]];

    for arguments in cases {
        assert_eq!(
            execute(&server, arguments).await,
            Resp::SimpleError(
                "-(error) ERR wrong number of arguments for 'get' command\r\n".into()
            ),
            "arguments: {arguments:?}"
        );
        assert_eq!(
            execute(&server, &["GET", "key"]).await,
            Resp::SimpleString("+original\r\n".into())
        );
    }
}

#[tokio::test]
async fn separate_database_instances_keep_command_results_isolated() {
    let first = database();
    let second = database();

    assert_eq!(
        execute(&first, &["SET", "key", "first"]).await,
        Resp::SimpleString("+OK\r\n".into())
    );
    assert_eq!(
        execute(&second, &["GET", "key"]).await,
        Resp::NullString("$-1\r\n".into())
    );
    assert_eq!(
        execute(&second, &["SET", "key", "second"]).await,
        Resp::SimpleString("+OK\r\n".into())
    );
    assert_eq!(
        execute(&first, &["GET", "key"]).await,
        Resp::SimpleString("+first\r\n".into())
    );
    assert_eq!(
        execute(&second, &["GET", "key"]).await,
        Resp::SimpleString("+second\r\n".into())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_requests_share_storage_without_losing_writes() {
    let server = database();
    let mut tasks = JoinSet::new();

    timeout(Duration::from_secs(5), async {
        for client in 0..32 {
            let server = server.clone();
            tasks.spawn(async move {
                let key = format!("key-{client}");
                let value = format!("value-{client}");

                assert_eq!(
                    execute(&server, &["SET", &key, &value]).await,
                    Resp::SimpleString("+OK\r\n".into())
                );
                assert_eq!(
                    execute(&server, &["GET", &key]).await,
                    Resp::SimpleString(format!("+{value}\r\n"))
                );
            });
        }

        while let Some(result) = tasks.join_next().await {
            result.expect("database request task panicked");
        }

        for client in 0..32 {
            let key = format!("key-{client}");
            assert_eq!(
                execute(&server, &["GET", &key]).await,
                Resp::SimpleString(format!("+value-{client}\r\n"))
            );
        }
    })
    .await
    .expect("concurrent database requests timed out");
}

#[tokio::test]
async fn del_removes_multiple_keys_and_counts_each_existing_key_once() {
    let server =
        database_with_values(&[("first", "value"), ("second", "value"), ("keep", "value")]);

    assert_eq!(
        execute(&server, &["DEL", "first", "missing", "first", "second"]).await,
        Resp::Integer(2)
    );
    for key in ["first", "second"] {
        assert_eq!(
            execute(&server, &["GET", key]).await,
            Resp::NullString("$-1\r\n".into())
        );
    }
    assert_eq!(
        execute(&server, &["GET", "keep"]).await,
        Resp::SimpleString("+value\r\n".into())
    );
    assert_eq!(
        execute(&server, &["DEL", "first", "second", "missing"]).await,
        Resp::Integer(0)
    );
}

#[tokio::test]
async fn del_command_names_are_case_insensitive_but_keys_are_case_sensitive() {
    let server = database();
    for command in ["del", "DEL", "dEl"] {
        assert_eq!(
            execute(&server, &["SET", "Key", "value"]).await,
            Resp::SimpleString("+OK\r\n".into())
        );

        assert_eq!(execute(&server, &[command, "key"]).await, Resp::Integer(0));
        assert_eq!(execute(&server, &[command, "Key"]).await, Resp::Integer(1));
    }
}

#[tokio::test]
async fn del_without_keys_returns_an_error_without_changing_data() {
    let server = database_with_values(&[("key", "value")]);

    assert_eq!(
        execute(&server, &["DEL"]).await,
        Resp::SimpleError("-(error) ERR wrong number of arguments for 'del' command\r\n".into())
    );
    assert_eq!(
        execute(&server, &["GET", "key"]).await,
        Resp::SimpleString("+value\r\n".into())
    );
}

#[tokio::test]
async fn del_accepts_an_empty_key() {
    let server = database();
    assert_eq!(
        execute(&server, &["SET", "", "value"]).await,
        Resp::SimpleString("+OK\r\n".into())
    );

    assert_eq!(execute(&server, &["DEL", ""]).await, Resp::Integer(1));
    assert_eq!(
        execute(&server, &["GET", ""]).await,
        Resp::NullString("$-1\r\n".into())
    );
}

#[tokio::test]
async fn ttl_returns_integer_sentinels_for_missing_and_persistent_keys() {
    let server = database();
    execute(&server, &["SET", "key", "value"]).await;

    assert_eq!(
        execute(&server, &["TTL", "missing"]).await,
        Resp::Integer(-2)
    );
    assert_eq!(execute(&server, &["TTL", "key"]).await, Resp::Integer(-1));
}

#[tokio::test]
async fn expire_returns_success_and_ttl_reports_remaining_seconds() {
    let server = database();
    execute(&server, &["SET", "key", "value"]).await;
    let started = std::time::Instant::now();

    assert_eq!(
        execute(&server, &["EXPIRE", "key", "60"]).await,
        Resp::Integer(1)
    );
    let response = execute(&server, &["TTL", "key"]).await;

    let minimum = 60 - started.elapsed().as_secs() as i64 - 1;
    assert!(
        matches!(response, Resp::Integer(ttl) if (minimum..=60).contains(&ttl)),
        "expected remaining seconds, got {response:?}"
    );
}

#[tokio::test]
async fn expire_returns_zero_for_a_missing_key() {
    let server = database();

    assert_eq!(
        execute(&server, &["EXPIRE", "missing", "60"]).await,
        Resp::Integer(0)
    );
    assert_eq!(
        execute(&server, &["TTL", "missing"]).await,
        Resp::Integer(-2)
    );
    assert_eq!(
        execute(&server, &["GET", "missing"]).await,
        Resp::NullString("$-1\r\n".into())
    );
}

#[tokio::test]
async fn zero_expiry_is_removed_by_the_server_expiration_sweep() {
    let server = database();
    execute(&server, &["SET", "key", "value"]).await;
    execute(&server, &["SET", "keep", "untouched"]).await;

    assert_eq!(
        execute(&server, &["EXPIRE", "key", "0"]).await,
        Resp::Integer(1)
    );
    let response = timeout(Duration::from_secs(5), async {
        let present = Resp::SimpleString("+value\r\n".into());
        loop {
            let response = execute(&server, &["GET", "key"]).await;
            if response != present {
                break response;
            }
            sleep(SLOW_CYCLE).await;
        }
    })
    .await
    .expect("server expiration sweep timed out");

    assert_eq!(response, Resp::NullString("$-1\r\n".into()));
    assert_eq!(execute(&server, &["TTL", "key"]).await, Resp::Integer(-2));
    assert_eq!(
        execute(&server, &["GET", "keep"]).await,
        Resp::SimpleString("+untouched\r\n".into())
    );
}

#[tokio::test]
async fn invalid_expire_argument_counts_return_errors_without_changing_data() {
    let server = database();
    execute(&server, &["SET", "key", "original"]).await;
    let cases: &[&[&str]] = &[
        &["EXPIRE"],
        &["EXPIRE", "key"],
        &["EXPIRE", "key", "0", "extra"],
    ];

    for arguments in cases {
        let response = execute(&server, arguments).await;
        assert!(
            matches!(&response, Resp::SimpleError(error)
                if error.contains("wrong number of arguments") && error.contains("expire")),
            "arguments: {arguments:?}, response: {response:?}"
        );
        assert_eq!(
            execute(&server, &["GET", "key"]).await,
            Resp::SimpleString("+original\r\n".into())
        );
        assert_eq!(execute(&server, &["TTL", "key"]).await, Resp::Integer(-1));
    }
}

#[tokio::test]
async fn invalid_ttl_argument_counts_return_errors_without_changing_data() {
    let server = database();
    execute(&server, &["SET", "key", "original"]).await;
    let cases: &[&[&str]] = &[&["TTL"], &["TTL", "key", "extra"]];

    for arguments in cases {
        let response = execute(&server, arguments).await;
        assert!(
            matches!(&response, Resp::SimpleError(error)
                if error.contains("wrong number of arguments") && error.contains("ttl")),
            "arguments: {arguments:?}, response: {response:?}"
        );
        assert_eq!(
            execute(&server, &["GET", "key"]).await,
            Resp::SimpleString("+original\r\n".into())
        );
    }
}

#[tokio::test]
async fn invalid_expire_seconds_return_an_error_without_panicking() {
    for seconds in ["not-a-number", "1.5", "", "18446744073709551616"] {
        let server = database();
        execute(&server, &["SET", "key", "original"]).await;

        let response = execute(&server, &["EXPIRE", "key", seconds]).await;

        assert!(
            matches!(&response, Resp::SimpleError(error)
                if error.contains("not an integer or out of range")),
            "seconds: {seconds:?}, response: {response:?}"
        );
        assert_eq!(
            execute(&server, &["GET", "key"]).await,
            Resp::SimpleString("+original\r\n".into())
        );
        assert_eq!(execute(&server, &["TTL", "key"]).await, Resp::Integer(-1));
    }
}

#[tokio::test]
async fn psync_sends_the_header_and_binary_rdb_in_one_reply() {
    let (_, receiver) = mpsc::channel(1);
    let mut server = Server::new(Storage::default(), receiver, "127.0.0.1".into(), 6379);
    server.config.repli_id = 42;
    server.config.repli_offset = 123;
    let rdb = server.generate_rdb();
    let header = format!("+FULLRESYNC 42 123\r\n${}\r\n", rdb.len());

    let command = b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n";
    let value = parse_buffer_to_resp(command, &mut 0).unwrap();
    let (sender, mut replies) = mpsc::channel(1);
    two_dis::server::process_request(
        Request {
            value,
            sender,
            bin: Vec::new(),
            is_from_leader_connection: true,
        },
        &mut server,
    )
    .await;

    let Some(ServerMessage::Bytes(bytes)) = replies.recv().await else {
        panic!("expected a binary PSYNC reply");
    };
    assert_eq!(bytes, [header.as_bytes(), &rdb].concat());
}

async fn subscribe_replica(server: &mpsc::Sender<ActorsMessage>) -> mpsc::Receiver<ServerMessage> {
    let (sender, mut replica) = mpsc::channel(3);
    let bin = b"*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n".to_vec();
    let value = parse_buffer_to_resp(&bin, &mut 0).unwrap();
    server
        .send(ActorsMessage::Client(Request {
            value,
            sender,
            bin,
            is_from_leader_connection: true,
        }))
        .await
        .expect("leader stopped before PSYNC");

    let reply = timeout(Duration::from_secs(5), replica.recv())
        .await
        .expect("timed out waiting for the PSYNC snapshot");
    let Some(ServerMessage::Bytes(snapshot)) = reply else {
        panic!("expected the PSYNC snapshot first");
    };
    assert!(snapshot.starts_with(b"+FULLRESYNC "));
    replica
}

#[tokio::test]
async fn replica_receives_original_set_and_del_frames_after_the_rdb() {
    let server = database();
    let mut replica = subscribe_replica(&server).await;

    assert_eq!(
        execute(&server, &["sEt", "key", "a\r\n\0b"]).await,
        Resp::SimpleString("+OK\r\n".into())
    );
    assert_eq!(execute(&server, &["DEL", "key"]).await, Resp::Integer(1));

    for expected in [
        &b"*3\r\n$3\r\nsEt\r\n$3\r\nkey\r\n$5\r\na\r\n\0b\r\n"[..],
        &b"*2\r\n$3\r\nDEL\r\n$3\r\nkey\r\n"[..],
    ] {
        let Ok(ServerMessage::Bytes(frame)) = replica.try_recv() else {
            panic!("expected a replicated command");
        };
        assert_eq!(frame, expected);
    }
}

#[tokio::test]
async fn replica_actors_apply_leader_writes_with_closed_reply_channels() {
    use two_dis::replication::ReplicaConfig;

    let leader = database();
    let (silent_sender, _) = mpsc::channel(1);

    timeout(Duration::from_secs(5), async {
        let mut replicas = Vec::new();
        for port in [6380, 6381] {
            let (replica, receiver) = mpsc::channel(32);
            let mut server = Server::new(Storage::default(), receiver, "127.0.0.1".into(), port);
            server
                .config
                .set_replication_values(Some(ReplicaConfig::new("127.0.0.1".into(), 6379)));
            tokio::spawn(run_server(server));
            replicas.push((replica, subscribe_replica(&leader).await));
        }

        for (args, expected) in [
            (
                &["SET", "key", "value"][..],
                Resp::SimpleString("+value\r\n".into()),
            ),
            (
                &["SET", "key", "new"][..],
                Resp::SimpleString("+new\r\n".into()),
            ),
            (
                &["APPEND", "key", "!"][..],
                Resp::SimpleString("+new!\r\n".into()),
            ),
            (&["DEL", "key"][..], Resp::NullString("$-1\r\n".into())),
        ] {
            execute(&leader, args).await;
            for (i, (replica, forwarded)) in replicas.iter_mut().enumerate() {
                let Some(ServerMessage::Bytes(bin)) = forwarded.recv().await else {
                    panic!("expected a forwarded command for replica {i}");
                };
                let mut index = 0;
                let value =
                    parse_buffer_to_resp(&bin, &mut index).expect("invalid forwarded command");
                assert_eq!(index, bin.len());
                replica
                    .send(ActorsMessage::Client(Request {
                        value,
                        sender: silent_sender.clone(),
                        bin,
                        is_from_leader_connection: true,
                    }))
                    .await
                    .expect("replica stopped before receiving the command");
                assert_eq!(
                    execute(replica, &["GET", "key"]).await,
                    expected,
                    "replica {i} after {args:?}"
                );
            }
        }
    })
    .await
    .expect("replication stalled");
}
