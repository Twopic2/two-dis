use std::{collections::HashMap, sync::Arc, time::Duration};

use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpStream, sync::{Mutex, mpsc}};

use crate::{actors::{self, ActorsMessage, ConnectionEnum, Request, Server, ServerMessage}, commands::process_commands, protocal::{Resp::{self, BulkString, Integer, NullString, SimpleError, SimpleString}, bulk_string, null_bulk_string, parse_buffer_to_resp, simple_error, simple_integer, simple_string}, storage::{DataTypes, Storage}};

/* 
    * The way RESP is used in Redis as a request-response protocol is the following:

    * Clients send commands to a Redis server as a RESP Array of Bulk Strings.
    * The server replies with one of the RESP types according to the command implementation.
*/

pub async fn hanlde_connection(stream: &mut TcpStream, 
    sender: mpsc::Sender<ActorsMessage>,
    leader_connection: bool) {
    let mut buffer = [0; 512];

    let (connection_sender, mut connection_receiver) =  mpsc::channel::<ServerMessage>(32);

    loop {
        tokio::select! {
            result = stream.read(&mut buffer) => {
                let size = match result {
                    Ok(0) => return,
                    Ok(size) => size,
                    Err(error) => {
                        eprintln!("Read error: {error}");
                        return;
                    }
                };

                let mut index = 0;
                let value = parse_buffer_to_resp(&buffer[..size], &mut index).unwrap();

                let request = Request {
                    value,
                    sender: connection_sender.clone(),
                    bin: buffer[..index].to_vec(),
                    is_from_leader_connection: leader_connection,
                };

                if sender.send(ActorsMessage::Client(request)).await.is_err() {
                    return;
                }
            }

            message = connection_receiver.recv() => {
                let Some(response) = message else { return };

                let bytes = match response {
                    ServerMessage::Data(value) => value.to_string().into_bytes(),
                    ServerMessage::Bytes(bytes) => bytes,
                };

                if stream.write_all(&bytes).await.is_err() {
                    return;
                }
            }
        }
}
}

/* 
    * The redis-cli sends requests based on Array of Bulk Strings
*/
pub async fn process_request(request: Request, server: &mut Server) {
    let elements = match request.value.clone() {
        Resp::SimpleString(_) => todo!(),
        Resp::SimpleError(_) => todo!(),
        Resp::Integer(_) => todo!(),
        Resp::BulkString(_) => todo!(),
        Resp::NullString(_) => todo!(),
        Resp::Array(resps) => {
            resps
        },
        Resp::NullArray => todo!(),
    };

    let mut commands = Vec::new();

    for elem in elements {
        if let Resp::BulkString(value) = elem {
            commands.push(value);
        }
    }

    if commands[0].eq_ignore_ascii_case("replconf") 
    && commands.get(1).is_some_and(|c| c.eq_ignore_ascii_case("ack")) {
        for waiter in &mut server.wait_handler_sender {
            if waiter.connection.same_channel(&request.sender) {
                let _ = waiter.wait_handler_sender.send(ServerMessage::Data(Resp::Integer(1))).await;
            }
        }

        return;
    }

    // ! This is so bad but who cares this is only meant to be a side hw
    let response = if commands[0].eq_ignore_ascii_case("psync") {
        let rdb = server.generate_rdb();
        let mut bytes = format!(
            "+FULLRESYNC {} {}\r\n${}\r\n",
            server.config.repli_id, server.config.repli_offset, rdb.len()
        ).into_bytes();
        // The binary snapshot has no trailing CRLF.
        bytes.extend_from_slice(&rdb);

        server.replicas.push(request.sender.clone());
        let active = server.replicas.iter().filter(|tx| !tx.is_closed()).count();
        println!(
            "Replica connected | Active replicas: {active} | Replication offset: {} ",
            server.config.repli_offset
        );
        ServerMessage::Bytes(bytes)
    } else {
        ServerMessage::Data(process_commands(&commands, &request, server).await)
    };

    let _ = request.sender.send(response).await;
    server.config.repli_offset += request.bin.len() as u64;
}

pub async fn wait_hanlder(timeout: u64,
    mut wait_handler_receiver: mpsc::Receiver<ServerMessage>) -> i64 {

    let mut interval_timer = tokio::time::interval(Duration::from_millis(timeout));
    interval_timer.tick().await;


    loop {
        tokio::select! {
            Some(_) = wait_handler_receiver.recv() => {
                return 1; 
            }
            _ = interval_timer.tick() => {
                return 0;
            }
        }
    }

}