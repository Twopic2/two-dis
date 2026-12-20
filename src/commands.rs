use tokio::{sync::mpsc, task::JoinSet};

use crate::{actors::{Request, Server, ServerMessage, WaitersQueue}, protocal::{Resp, bulk_string, null_bulk_string, simple_error, simple_string}, server::wait_hanlder};

pub async fn process_commands(commands: &[String], request: &Request, server: &mut Server) -> Resp {
    match commands[0].to_lowercase().as_str() {
        "ping" => {
            if request.is_from_leader_connection {
                return Resp::NullArray;
            }

            let ping = simple_string("PONG");
            return Resp::SimpleString(ping)
        },
        "echo" => {
            let echo = bulk_string(&commands[1]);
            return Resp::BulkString(echo)
        }
        "set" => {
            if commands.len() != 3 {
                let error = simple_error("(error) ERR wrong number of arguments for 'set' command");
                return Resp::SimpleError(error)
            }

            if server.config.is_replica.is_some() && !request.is_from_leader_connection {
                let error = simple_error("Invalid connection");
                return Resp::SimpleError(error)
            }

            if server.config.is_replica.is_none() {
                server.is_writing = true;
            }

            let value = match server.storage.set(commands[1].clone(), commands[2].clone()) {
                Ok(v) => v,
                Err(_) => todo!(),
            };
            
            let value = simple_string(&value);

            for replica_sender in server.replicas.iter() {
                replica_sender.send(ServerMessage::Bytes(request.bin.clone())).await.unwrap();
            }

            if request.is_from_leader_connection {
                return Resp::NullArray;
            }

            return Resp::SimpleString(value)
        },
        "get" => {
            if commands.len() != 2 {
                let error = simple_error("(error) ERR wrong number of arguments for 'get' command");
                return Resp::SimpleError(error)  
            }

            if let Some(v) = server.storage.get(commands[1].clone()) {
                let value = simple_string(&v);
                return Resp::SimpleString(value) 
            } else {
                let null = null_bulk_string();
                return Resp::NullString(null)
            }   
        },
        "del" => {
            if commands.len() < 2 {
                let error = simple_error("(error) ERR wrong number of arguments for 'del' command");
                return Resp::SimpleError(error)
            }

            if server.config.is_replica.is_none() {
                server.is_writing = true;
            }

            let deletion_num: usize = commands[1..]
                .iter()
                .map(|key| server.storage.del(key.clone()))
                .sum();

            for replica_sender in server.replicas.iter() {
                replica_sender.send(ServerMessage::Bytes(request.bin.clone())).await.unwrap();
            }

            Resp::Integer(deletion_num as i64)            
        }
        "append" => {
            if commands.len() != 3 {
                let error = simple_error("(error) ERR wrong number of arguments for 'append' command");
                return Resp::SimpleError(error)
            }

            if server.config.is_replica.is_none() {
                server.is_writing = true;
            }

            let insertion_num = server.storage.append(commands[1].clone(), commands[2].clone());

            for replica_sender in server.replicas.iter() {
                replica_sender.send(ServerMessage::Bytes(request.bin.clone())).await.unwrap();
            }

            Resp::Integer(insertion_num as i64)
        }
        "expire" => {
            if commands.len() != 3 {
                let error = simple_error("(error) ERR wrong number of arguments for 'expire' command");
                return Resp::SimpleError(error);
            }

            let Ok(seconds) = commands[2].parse::<u64>() else {
                let error = simple_error("(error) ERR value is not an integer or out of range");
                return Resp::SimpleError(error);
            };

            let message = server.storage.expire(commands[1].clone(), seconds);
            Resp::Integer(message)
        },
        "ttl" => {
            if commands.len() != 2 {
                let error = simple_error("(error) ERR wrong number of arguments for 'ttl' command");
                return Resp::SimpleError(error)
            }

            let ttl = server.storage.time_to_live(commands[1].clone());
            Resp::Integer(ttl)
        },
        "replconf" => {
            if server.config.is_replica.is_none() {
                return Resp::SimpleString(simple_string("OK"));
            }
            if commands.len() != 3
                || !commands[1].eq_ignore_ascii_case("GETACK")
                || commands[2] != "*"
            {
                return Resp::SimpleError(simple_error("ERR syntax error"));
            }

            Resp::Array(vec![
                Resp::BulkString("REPLCONF".into()),
                Resp::BulkString("ACK".into()),
                Resp::BulkString(server.config.repli_offset.to_string()),
            ])
        },
        "wait" => {
            if commands.len() == 1 {
                return Resp::Integer(server.replicas.len() as i64);
            }

            if !server.is_writing {
                return Resp::Integer(server.replicas.len() as i64);
            }

            let num_replicas = commands[1].parse::<u64>().unwrap();
            let wait_time = commands[2].parse::<u64>().unwrap();

            server.is_writing = false;

            let resp =Resp::Array(vec![
                    Resp::BulkString("REPLCONF".into()),
                    Resp::BulkString("GETACK".into()),
                    Resp::BulkString(server.config.repli_offset.to_string()),
                ]);
            
            for replica_sender in server.replicas.iter() {
                replica_sender.send(ServerMessage::Data(resp.clone())).await.unwrap();
            }
            
         
            let mut tasks = JoinSet::new();

            for replica in server.replicas.iter() {
                let (tx, rx) = mpsc::channel::<ServerMessage>(1);

                server.wait_handler_sender.push(WaitersQueue {
                    connection: replica.clone(),
                    wait_handler_sender: tx,
                });


                tasks.spawn(async move {
                    wait_hanlder(wait_time, rx).await
                });
            }

            let client = request.sender.clone();
            let mut count = 0;

            tokio::spawn(async move {
                while let Some(result) = tasks.join_next().await {
                    if let Ok(value) = result {
                        count += value;
                    }

                    if count >= num_replicas as i64 {
                        break;
                    }
                }

                let _ = client.send(
                    ServerMessage::Data(Resp::Integer(count))
                ).await;
            });

            Resp::Integer(count)
        }
        _ => {
            let error = simple_string("command not found");
            return Resp::SimpleError(error)
        }
    }
}
