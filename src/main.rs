use std::{sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
}, time::Duration};

use anyhow::Error;
use tokio::{net::TcpListener, sync::{Mutex, mpsc}, time::interval};
use two_dis::{actors::{ConnectionEnum, Request, Server, ServerMessage, run_server}, server::{hanlde_connection}, storage::Storage};
/*
    ! Note

    * \r\n (CRLF) would be the protocol's terminator

*/

#[tokio::main]
async fn main() -> Result<(), Error> {
    console_subscriber::init();

    let listener = TcpListener::bind("127.0.0.1:6379").await?;
    
    println!("Two-dis server initializing ---------");
    println!("Redis server listening on {}", listener.local_addr()?);
    println!("----------------------------------");

    let count = Arc::new(AtomicUsize::new(0));    

    let (connection_sender, connection_receiver) =  mpsc::channel::<Request>(32);

    let storage = Storage::default();
    let server = Server::new(storage, connection_receiver);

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
                            hanlde_connection(&mut stream, value.clone()).await;

                            let users = count.fetch_sub(1, Ordering::Relaxed) - 1;

                            println!("User disconnected | Concurrent users: {users}");
                        });
                    }
                    Err(error) => {
                        eprintln!("Connection error: {error}");
                    }
                }
            } 
        }
    }
}
