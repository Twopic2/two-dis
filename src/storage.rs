
/* 
    * Credit
    * https://redis.io/docs/latest/develop/data-types/
*/

use std::{collections::HashMap, time::{Duration, Instant}};

#[derive(Clone)]
pub enum DataTypes {
    String(String),
    Array(Vec<String>)
}

#[derive(Clone)]
pub struct ExpireDataType {
    pub expiry_duration: Duration,
    pub expiry_init: Instant,
}

impl ExpireDataType {
    pub fn new(expiry_duration: Duration, expiry_init: Instant) -> Self {
        Self { expiry_duration, expiry_init}
    }
}

#[derive(Default)]
pub struct Storage {
    storage: HashMap<String, DataTypes>,
    expire_storage: HashMap<String, ExpireDataType>,
}

impl Storage {
    pub fn set(&mut self, key: String, value: String) -> Result<String, ()> {
        self.storage.insert(key, DataTypes::String(value));
        Ok(String::from("OK"))
    }

    // TODO: Make sure to set up array of keys
    pub fn del(&mut self, key: String) -> usize {
        if let Some(_) = self.storage.remove(&key) {
           1 
        } else {
           0    
        }
    }

    pub fn append(&mut self, key: String, value: String) -> usize {
        match self.storage.get_mut(&key) {
            Some(v) => {
                match v {
                    DataTypes::String(s) => {
                        s.push_str(&value);
                        s.len()
                    }
                    _ => 0,
                }
            }
            None => {
                let len = value.len();

                self.storage.insert(
                    key,
                    DataTypes::String(value),
                );

                len
            }
        }
    }

    pub fn get(&mut self, key:  String) -> Option<String> {
        match self.storage.get(&key) {
            Some(DataTypes::String(value)) => {
               Some(value.clone()) 
            }
            None => {
                None
            }
            _ => {
                todo!()
            }
        }
    }

    pub fn time_to_live(&mut self, key: String) -> i64 {
        if !self.storage.contains_key(&key) {
            return -2
        } else if self.storage.contains_key(&key) && !self.expire_storage.contains_key(&key) {
            return -1
        }

        let curr_time = Instant::now();
        let value = self.expire_storage.get(&key).unwrap();
        
        let ttl = value.expiry_duration - curr_time.duration_since(value.expiry_init);
        ttl.as_secs() as i64 
    }

    // TODO: Add more arguments
    pub fn expire(&mut self, key: String, seconds: u64) -> i64 {
        if !self.storage.contains_key(&key) {
            return 0
        }
        let now = Instant::now();

        let expire = ExpireDataType::new( Duration::from_secs(seconds), now); 
        self.expire_storage.insert(key, expire);

        1
    }

    pub fn expire_key(&mut self) {
        if self.expire_storage.is_empty() {
            return;
        }

        let curr_time = Instant::now();

        self.expire_storage.retain(|key, value| {
            let elapsed = curr_time.duration_since(value.expiry_init);

            if elapsed >= value.expiry_duration {
                self.storage.remove(key);
                false
            } else {
                true
            }
        });
    }
}
