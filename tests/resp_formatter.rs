use two_dis::protocal::{Resp, array};

#[test]
fn formats_empty_array() {
    assert_eq!(array(&[]), "*0\r\n");
}

#[test]
fn formats_command_array_as_bulk_strings() {
    let values = [
        Resp::BulkString("ECHO".into()),
        Resp::BulkString("hello".into()),
    ];

    assert_eq!(array(&values), "*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n");
}

#[test]
fn preserves_types_and_order_in_mixed_array() {
    let values = [
        Resp::SimpleString("OK".into()),
        Resp::SimpleError("ERR example".into()),
        Resp::Integer(-42),
        Resp::BulkString("hello".into()),
    ];

    assert_eq!(
        array(&values),
        "*4\r\n+OK\r\n-ERR example\r\n:-42\r\n$5\r\nhello\r\n"
    );
}

#[test]
fn formats_nested_arrays_with_independent_element_counts() {
    let values = [
        Resp::Integer(1),
        Resp::Array(vec![
            Resp::BulkString("hi".into()),
            Resp::Array(vec![Resp::SimpleString("OK".into())]),
        ]),
        Resp::Array(vec![]),
    ];

    assert_eq!(
        array(&values),
        "*3\r\n:1\r\n*2\r\n$2\r\nhi\r\n*1\r\n+OK\r\n*0\r\n"
    );
}

#[test]
fn uses_byte_lengths_for_unicode_and_multiline_bulk_strings() {
    let values = [
        Resp::BulkString("héllo".into()),
        Resp::BulkString("a\r\nb".into()),
    ];

    assert_eq!(array(&values), "*2\r\n$6\r\nhéllo\r\n$4\r\na\r\nb\r\n");
}

#[tokio::test]
async fn encoded_server_replies_preserve_binary_bytes() -> std::io::Result<()> {
    check_binary_replies(true).await?;
    check_binary_replies(false).await
}

async fn check_binary_replies(leader_connection: bool) -> std::io::Result<()> {
    use std::time::Duration;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::mpsc,
        time::timeout,
    };
    use two_dis::{
        actors::{ActorsMessage, ServerMessage},
        server::hanlde_connection,
    };

    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let mut client = TcpStream::connect(listener.local_addr()?).await?;
    let (mut stream, _) = listener.accept().await?;
    let (sender, mut requests) = mpsc::channel(1);
    tokio::spawn(async move { hanlde_connection(&mut stream, sender, leader_connection).await });

    timeout(Duration::from_secs(2), async {
        for frame in [
            &b"$3\r\n\xff\x00\x80\r\n"[..],
            b"*1\r\n$3\r\n\xff\x00\x80\r\n",
        ] {
            client.write_all(b"*1\r\n$4\r\nPING\r\n").await?;
            let Some(ActorsMessage::Client(request)) = requests.recv().await else {
                panic!("connection closed before dispatching the request");
            };
            assert_eq!(request.is_from_leader_connection, leader_connection);
            request
                .sender
                .send(ServerMessage::Bytes(frame.to_vec()))
                .await
                .expect("connection closed before receiving the reply");
            let mut actual = vec![0; frame.len()];
            client.read_exact(&mut actual).await?;
            assert_eq!(actual, frame);
        }
        Ok(())
    })
    .await
    .expect("timed out waiting for a binary reply")
}
