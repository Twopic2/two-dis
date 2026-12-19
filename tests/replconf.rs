use std::time::Duration;

use tokio::{sync::mpsc, time::timeout};
use two_dis::{
    actors::{Request, Server, ServerMessage, WaitersQueue},
    commands::process_commands,
    protocal::{Resp, parse_buffer_to_resp, string_array},
    replication::ReplicaConfig,
    server::{process_request, wait_hanlder},
    storage::Storage,
};

fn leader() -> Server {
    let (_, receiver) = mpsc::channel(1);
    Server::new(Storage::default(), receiver, "127.0.0.1".into(), 6379)
}

fn replica() -> Server {
    let (_, receiver) = mpsc::channel(1);
    let mut server = Server::new(Storage::default(), receiver, "127.0.0.1".into(), 6380);
    server
        .config
        .set_replication_values(Some(ReplicaConfig::new("127.0.0.1".into(), 6379)));
    server
}

fn command(args: &[&str], sender: mpsc::Sender<ServerMessage>) -> (Vec<String>, Request) {
    let args: Vec<_> = args.iter().map(|arg| arg.to_string()).collect();
    let bin = string_array(&args).into_bytes();
    let value = parse_buffer_to_resp(&bin, &mut 0).unwrap();
    let request = Request {
        value,
        sender,
        bin,
        is_from_leader_connection: false,
    };
    (args, request)
}

// Test the original command handler's returned RESP value. The actor routes
// incoming REPLCONF messages to its waiters separately.
async fn execute(server: &mut Server, args: &[&str]) -> Resp {
    let (sender, _replies) = mpsc::channel(1);
    let (args, request) = command(args, sender);
    process_commands(&args, &request, server).await
}

#[tokio::test]
async fn replconf_listening_port_returns_ok() {
    let mut server = leader();

    assert_eq!(
        execute(&mut server, &["REPLCONF", "listening-port", "6380"]).await,
        Resp::SimpleString("+OK\r\n".into())
    );
}

#[tokio::test]
async fn replconf_capa_returns_ok() {
    let mut server = leader();

    for capability in ["psync", "psync2"] {
        assert_eq!(
            execute(&mut server, &["REPLCONF", "capa", capability]).await,
            Resp::SimpleString("+OK\r\n".into()),
            "capability: {capability}"
        );
    }
}

#[tokio::test]
async fn getack_returns_three_bulk_strings_with_zero_initial_offset() {
    let mut server = replica();
    let response = execute(&mut server, &["REPLCONF", "GETACK", "*"]).await;
    assert_eq!(
        response.to_string(),
        "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$1\r\n0\r\n"
    );
}

#[tokio::test]
async fn getack_is_case_insensitive_and_reports_the_current_offset() {
    let mut server = replica();
    server.config.repli_offset = 123;
    let response = execute(&mut server, &["rEpLcOnF", "gEtAcK", "*"]).await;
    assert_eq!(
        response.to_string(),
        "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$3\r\n123\r\n"
    );
}

#[tokio::test]
async fn replica_rejects_invalid_replconf_arguments() {
    let mut server = replica();
    for args in [
        &["REPLCONF"][..],
        &["REPLCONF", "GETACK"],
        &["REPLCONF", "GETACK", "*", "extra"],
        &["REPLCONF", "GETACK", "other"],
        &["REPLCONF", "unknown", "*"],
    ] {
        let response = execute(&mut server, args).await;
        assert!(
            matches!(&response, Resp::SimpleError(message) if message.starts_with("-ERR")),
            "{args:?} returned {response:?}"
        );
    }
}

#[tokio::test]
async fn wait_counts_connected_replicas_without_a_pending_write() {
    let mut server = leader();
    let (first, _first_rx) = mpsc::channel(1);
    let (second, _second_rx) = mpsc::channel(1);
    server.replicas.extend([first, second]);

    assert_eq!(execute(&mut server, &["WAIT"]).await, Resp::Integer(2));
    assert_eq!(
        execute(&mut server, &["WAIT", "1", "50"]).await,
        Resp::Integer(2)
    );
}

#[tokio::test]
async fn wait_after_set_requests_the_current_offset_and_times_out_without_an_ack() {
    let mut server = leader();
    let (replica, mut stream) = mpsc::channel(2);
    server.replicas.push(replica);
    server.config.repli_offset = 123;

    assert_eq!(
        execute(&mut server, &["SET", "key", "value"]).await,
        Resp::SimpleString("+OK\r\n".into())
    );
    assert!(matches!(stream.try_recv(), Ok(ServerMessage::Bytes(_))));

    let count = timeout(
        Duration::from_secs(2),
        execute(&mut server, &["WAIT", "1", "20"]),
    )
    .await
    .expect("WAIT did not time out");
    assert_eq!(count, Resp::Integer(0));
    let Ok(ServerMessage::Data(getack)) = stream.try_recv() else {
        panic!("expected a GETACK request");
    };
    assert_eq!(
        getack,
        Resp::Array(vec![
            Resp::BulkString("REPLCONF".into()),
            Resp::BulkString("GETACK".into()),
            Resp::BulkString("123".into()),
        ])
    );
    assert_eq!(
        execute(&mut server, &["PING"]).await,
        Resp::SimpleString("+PONG\r\n".into())
    );
}

#[tokio::test]
async fn ack_reaches_only_the_matching_replica_waiter() {
    let mut server = leader();
    let (first, _first_rx) = mpsc::channel(1);
    let (second, _second_rx) = mpsc::channel(1);
    let (first_tx, first_acks) = mpsc::channel(1);
    let (second_tx, second_acks) = mpsc::channel(1);
    server.wait_handler_sender.extend([
        WaitersQueue {
            connection: first.clone(),
            wait_handler_sender: first_tx,
        },
        WaitersQueue {
            connection: second,
            wait_handler_sender: second_tx,
        },
    ]);

    let (_, ack) = command(&["REPLCONF", "ACK", "0"], first);
    process_request(ack, &mut server).await;
    assert_eq!(wait_hanlder(1000, first_acks).await, 1);
    assert_eq!(wait_hanlder(20, second_acks).await, 0);
}

#[tokio::test]
async fn replicated_commands_return_the_original_handler_values() {
    let mut server = replica();
    let (sender, _replies) = mpsc::channel(1);
    for (args, expected) in [
        (&["PING"][..], Resp::NullArray),
        (&["SET", "key", "value"], Resp::NullArray),
        (&["APPEND", "key", "!"], Resp::Integer(6)),
        (&["DEL", "key"], Resp::Integer(1)),
    ] {
        let (args, mut request) = command(args, sender.clone());
        request.is_from_leader_connection = true;
        assert_eq!(
            process_commands(&args, &request, &mut server).await,
            expected,
            "{args:?}"
        );
    }
}
