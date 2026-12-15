use tokio::{sync::mpsc, time::{MissedTickBehavior, interval}};

use crate::{SLOW_CYCLE, protocal::Resp, server::process_request, storage::Storage};

/*  
    * Notes
    * Written logic for actors model
*/

pub enum ConnectionEnum {
    Reqeust(Request),
}

pub enum ServerMessage {
    Data(Resp),
}

pub struct Request {
    pub value: Resp,
    pub sender: mpsc::Sender<ServerMessage>,
}

pub struct Server {
    pub storage: Storage,
    pub crx: mpsc::Receiver<Request>,
}

impl Server {
    pub fn new(storage: Storage, crx: mpsc::Receiver<Request>) -> Self {
        Self { storage, crx }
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
                    Some(message) => {
                        process_request(message, &mut server).await;
                    }
                    None => break,
                }
            }
            
            _ = expire_interval.tick() => {
                server.storage.expire_key();
            }
        }
    }
}
