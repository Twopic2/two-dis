/* 
    * How replication works
*/

use std::{io::{Error, ErrorKind}, sync::mpsc};

use rand::{random, rng};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream}};

use crate::protocal::{Resp, parse_buffer_to_resp, string_array};

#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub host: String,
    pub port: u16,
    pub is_replica: Option<ReplicaConfig>,
    pub repli_id: u64,
    pub repli_offset: u64,
}

impl ServerConfig {
    pub fn set_leader(leader_host: String, leader_port: u16) -> Self {
        let x = rand::random::<u64>();

        Self {
            host: leader_host,
            port: leader_port,
            is_replica: None,
            repli_id: x,
            repli_offset: 0,
        }
    }

    pub fn set_replication_values(&mut self, is_replica: Option<ReplicaConfig>) {
        self.is_replica = is_replica
    }
}

#[derive(Debug, Clone)]
pub struct ReplicaConfig {
    pub leader_host: String,
    pub leader_port: u16,
}

impl ReplicaConfig {
    pub fn new(leader_host: String, leader_port: u16) -> Self {
        Self {
            leader_host,
            leader_port,
        }
    }
}

pub async fn connect_to_leader(leader_host: &str, leader_port: u16) -> anyhow::Result<TcpStream> {
    let master_addr = format!("{}:{}", leader_host, leader_port);

    let value = match TcpStream::connect(&master_addr).await {
        Ok(stream) => {
            stream
        }   
        Err(err) => {
            return Err(err.into());
        }
    };

    Ok(value)
}

pub async fn send_handshake_to_leader(stream: &mut TcpStream, port: u16) -> Result<(u64, u64), std::io::Error> {
    let ping = string_array(&["PING".to_string()]);
    let _ = stream.write_all(ping.as_bytes()).await;

    let mut buffer = [0; 512];

    let bytes_read_ = stream.read(&mut buffer).await;

    if let Err(err) = bytes_read_ {
        return Err(err)
    }

    // * Replia sends to leader
    let message_vec: Vec<String> = vec!["REPLCONF".to_string(), "listening-port".to_string(), port.to_string()];
    let replconf = string_array(&message_vec);    
    let _ = stream.write_all(replconf.as_bytes()).await;

    let bytes_read_ = stream.read(&mut buffer).await;

    // * Replia sends to leader
    let message_vec: Vec<String> = vec!["REPLCONF".to_string(), "capa".to_string(), "psync2".to_string()];
    let replconf = string_array(&message_vec);
    let _ = stream.write_all(replconf.as_bytes()).await;

    let bytes_read_ = stream.read(&mut buffer).await;

    // * Replia sends to leader
    let message_vec: Vec<String> = vec!["PSYNC".to_string(), "?".to_string(), "-1".to_string()];
    let replconf = string_array(&message_vec);
    let _ = stream.write_all(replconf.as_bytes()).await;

    let bytes_read = stream.read(&mut buffer).await?;
    parse_fullresync(&buffer[..bytes_read])
}

fn parse_fullresync(buffer: &[u8]) -> std::io::Result<(u64, u64)> {
    let mut index = 0;
    let Ok(Resp::SimpleString(value)) = parse_buffer_to_resp(buffer, &mut index) else {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "Expected a RESP simple string",
        ));
    };

    let parts: Vec<_> = value.split_whitespace().collect();
    let ["FULLRESYNC", id, offset] = parts.as_slice() else {
        return Err(Error::new(
            ErrorKind::InvalidData,
            "Expected FULLRESYNC reply",
        ));
    };
    let offset = offset
        .parse::<u64>()
        .map_err(|err| Error::new(ErrorKind::InvalidData, err))?;

    let id = id
        .parse::<u64>()
        .map_err(|err| Error::new(ErrorKind::InvalidData, err))?;
    Ok((id, offset))
}
