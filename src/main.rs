use std::{fmt::format, sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
}, time::Duration};

use anyhow::{Error, anyhow};
use tokio::{io::AsyncReadExt, net::{TcpListener, TcpStream}, sync::{Mutex, mpsc}, time::interval};
use two_dis::{actors::{ActorsMessage, ConnectionEnum, Request, Server, ServerMessage, run_server}, protocal::parse_buffer_to_resp, replication::{ReplicaConfig, connect_to_leader, send_handshake_to_leader}, server::hanlde_connection, storage::Storage};

use clap::Parser;

/*
    ! Note

    * \r\n (CRLF) would be the protocol's terminator

*/

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    #[arg(
        short = 'H',
        long,
        help = "The host address to bind the server to",
        default_value_t = String::from("127.0.0.1")
    )]
    host: String,

    #[arg(
        short,
        long,
        help = "The TCP port to use for the server",
        default_value_t = 6379
    )]
    port: u16,
    
    #[arg(
        short,
        long,
        help = "The master server for this replica, in the form `address port`"
    )]
    replicaof: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args = Args::parse();

    // console_subscriber::init();

    let formated_args = format!("{}:{}", args.host.clone(), args.port);
    let listener = TcpListener::bind(formated_args).await?;
    
    println!("Two-dis server initializing ---------");
    println!("Redis server listening on {}", listener.local_addr()?);
    println!("----------------------------------");

    let count = Arc::new(AtomicUsize::new(0));    

    let (connection_sender, connection_receiver) =  mpsc::channel::<ActorsMessage>(32);
    
    let storage = Storage::default();
    let mut server = Server::new(storage, connection_receiver, args.host, args.port);

    let mut is_replica = false;
    if let Some(repli) = args.replicaof {
        let parts: Vec<&str> = repli.split(" ").collect();
        let repli_config = ReplicaConfig::new(parts[0].to_string(), parts[1].parse::<u16>().unwrap());
        server.config.set_replication_values(Some(repli_config));
        is_replica = true;
    }

    if !is_replica {
        tokio::spawn(async move {
            run_server(server).await;
        });

        loop {
            tokio::select! {
                result = listener.accept() => {
                    match result {
                        Ok((mut stream, _)) => {
                            let count = Arc::clone(&count);
                            let users = count.fetch_add(1, Ordering::Relaxed) + 1;

                            println!("User connected | Concurrent users: {users}");

                            let value = connection_sender.clone();
                            tokio::spawn(async move {
                                hanlde_connection(&mut stream, value, false).await;

                                let users = count.fetch_sub(1, Ordering::Relaxed) - 1;

                                println!("User disconnected | Concurrent users: {users}");
                            });
                        }
                        Err(error) => {
                            eprintln!("Connection error: {error}");
                        }
                    }
                },
            }
        }
    } else  // * This loop is to handle replicas servers 
    { 
        let leader = server.config.is_replica.as_ref().ok_or_else(|| anyhow!("Missing leader configuration"))?;

        let mut leader_stream = connect_to_leader(&leader.leader_host, leader.leader_port).await?;
        
        if let Ok(value) = send_handshake_to_leader(&mut leader_stream, server.config.port).await {
            server.config.repli_id = value.0;
            server.config.repli_offset = value.1;
            println!(
                "Connected to leader {}:{} | Replication offset: {}",
                leader.leader_host, leader.leader_port, server.config.repli_offset
            );
        } else {
            return Err(anyhow!("idk, its 4am"))
        };

        tokio::spawn(async move {
            run_server(server).await;
        });

        let mut buffer = Vec::with_capacity(512);
        let (silent_sender, _) = mpsc::channel::<ServerMessage>(1);
        loop {
            tokio::select! {
                result = listener.accept() => {
                    match result {
                        Ok((mut stream, _)) => {
                            let count = Arc::clone(&count);
                            let users = count.fetch_add(1, Ordering::Relaxed) + 1;

                            println!("User connected | Concurrent users: {users}");

                            let value = connection_sender.clone();
                            tokio::spawn(async move {
                                hanlde_connection(&mut stream, value, false).await;

                                let users = count.fetch_sub(1, Ordering::Relaxed) - 1;

                                println!("User disconnected | Concurrent users: {users}");
                            });
                        }
                        Err(error) => {
                            eprintln!("Connection error: {error}");
                        }
                    }
                },

                result = leader_stream.read_buf(&mut buffer) => {
                    match result {
                        Ok(0) => {
                            anyhow::bail!("Leader disconnected");
                        },
                        Ok(size) => {
                            let mut index = 0;

                            while index < size {
                                let start = index;

                                let request = parse_buffer_to_resp(&buffer[..size], &mut index).unwrap();

                                let request_2 = Request {
                                    value: request.clone(),
                                    sender: silent_sender.clone(),
                                    bin: buffer[start..index].to_vec(),
                                    is_from_leader_connection: true,
                                };

                                let request_2 = ActorsMessage::Client(request_2);
                                connection_sender.send(request_2).await?;
                            }

                            buffer.drain(..index);
                        },
                        
                        Err(error) => {
                            eprintln!("Connection error: {error}");
                        },
                    }

                }
            }
        }
    }
}
