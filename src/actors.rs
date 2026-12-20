use tokio::{sync::mpsc, time::{MissedTickBehavior, interval}};

use crate::{SLOW_CYCLE, protocal::Resp, replication::ServerConfig, server::process_request, storage::Storage};

/*  
    * Notes
    * Written logic for actors model
*/

pub enum ConnectionEnum {
    Reqeust(Request),
}

pub enum ServerMessage {
    Data(Resp),
    Bytes(Vec<u8>),
}

pub enum ActorsMessage {
    Client(Request),
}

pub struct Request {
    pub value: Resp,
    pub sender: mpsc::Sender<ServerMessage>,
    pub bin: Vec<u8>,
    pub is_from_leader_connection: bool,
}

pub struct WaitersQueue {
    pub connection: mpsc::Sender<ServerMessage>,
    pub wait_handler_sender: mpsc::Sender<ServerMessage>,
}

pub struct Server {
    pub storage: Storage,
    pub crx: mpsc::Receiver<ActorsMessage>,
    pub config: ServerConfig,
    pub replicas: Vec<mpsc::Sender<ServerMessage>>,
    pub is_writing: bool,
    pub wait_handler_sender: Vec<WaitersQueue>,
}

impl Server {
    pub fn new(storage: Storage, crx: mpsc::Receiver<ActorsMessage>, host: String, port: u16) -> Self {
        let config = ServerConfig::set_leader(host, port);
        Self { storage, crx, config, replicas: Vec::new(), is_writing: false, wait_handler_sender: Vec::new() }
    }

    pub fn generate_rdb(&self) -> Vec<u8> {
        let v: Vec<u8> = vec![
            0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfa, 0x09, 0x72, 0x65, 0x64,
            0x69, 0x73, 0x2d, 0x76, 0x65, 0x72, 0x05, 0x37, 0x2e, 0x32, 0x2e, 0x30, 0xfa, 0x0a,
            0x72, 0x65, 0x64, 0x69, 0x73, 0x2d, 0x62, 0x69, 0x74, 0x73, 0xc0, 0x40, 0xfa, 0x05,
            0x63, 0x74, 0x69, 0x6d, 0x65, 0xc2, 0x6d, 0x08, 0xbc, 0x65, 0xfa, 0x08, 0x75, 0x73,
            0x65, 0x64, 0x2d, 0x6d, 0x65, 0x6d, 0xc2, 0xb0, 0xc4, 0x10, 0x00, 0xfa, 0x08, 0x61,
            0x6f, 0x66, 0x2d, 0x62, 0x61, 0x73, 0x65, 0xc0, 0x00, 0xff, 0xf0, 0x6e, 0x3b, 0xfe,
            0xc0, 0xff, 0x5a, 0xa2,
        ];

        v
    }
}

/* 
    * Compared to having multiple clients mut our server. We have one Server struct 
    * which processes requests in a FIFO order with channels. This makes it where only 
    * the actor process stuff
 */
pub async fn run_server(mut server: Server) {
    let mut expire_interval = interval(SLOW_CYCLE);

    expire_interval.set_missed_tick_behavior(
        MissedTickBehavior::Skip
    );

    loop {
        tokio::select! {
            message = server.crx.recv() => {
                match message {
                    Some(ActorsMessage::Client(request)) => {
                        process_request(request, &mut server).await;

                        for (key, value) in server.storage.storage.iter() {
                            println!("key {}: value: {:?}", key, value)
                        }
                    },
                    None => break,
                }
            }
            
            _ = expire_interval.tick(), if server.config.is_replica.is_none() => {
                server.storage.expire_key();
            }
        }
    }
}
