//! # Pure Rust `redb` Embedded Persistence Store
//!
//! Provides zero-C-dependency ACID transactional storage using `redb`.

use super::{PersistenceError, PersistenceStore, StoredRetainedMessage, StoredSession};
use bytes::Bytes;
use mqtt_packet::QoS;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

const RETAINED_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("retained_v1");
const SESSIONS_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("sessions_v1");

/// `redb` database wrapper implementing `PersistenceStore`.
pub struct RedbPersistenceStore {
    db: Arc<Database>,
}

impl RedbPersistenceStore {
    /// Opens or creates a `redb` persistent store at the specified file path.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, PersistenceError> {
        let db = Database::create(path).map_err(|e| PersistenceError::Database(e.to_string()))?;

        // Initialize tables in a write transaction
        let write_txn = db
            .begin_write()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        {
            let _ = write_txn
                .open_table(RETAINED_TABLE)
                .map_err(|e| PersistenceError::Database(e.to_string()))?;
            let _ = write_txn
                .open_table(SESSIONS_TABLE)
                .map_err(|e| PersistenceError::Database(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;

        Ok(Self { db: Arc::new(db) })`````````````````````````````````````````````````````````````````````````````````
    }
}

impl PersistenceStore for RedbPersistenceStore {
    fn save_retained(&self, msg: &StoredRetainedMessage) -> Result<(), PersistenceError> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(RETAINED_TABLE)
                .map_err(|e| PersistenceError::Database(e.to_string()))?;

            let mut encoded = Vec::with_capacity(1 + msg.payload.len());
            encoded.push(msg.qos as u8);
            encoded.extend_from_slice(&msg.payload);

            table
                .insert(msg.topic.as_str(), encoded.as_slice())
                .map_err(|e| PersistenceError::Database(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        Ok(())
    }

    fn delete_retained(&self, topic: &str) -> Result<(), PersistenceError> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(RETAINED_TABLE)
                .map_err(|e| PersistenceError::Database(e.to_string()))?;
            table
                .remove(topic)
                .map_err(|e| PersistenceError::Database(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        Ok(())
    }

    fn load_all_retained(&self) -> Result<Vec<StoredRetainedMessage>, PersistenceError> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        let table = read_txn
            .open_table(RETAINED_TABLE)
            .map_err(|e| PersistenceError::Database(e.to_string()))?;

        let mut results = Vec::new();
        let iter = table
            .iter()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;

        for entry_res in iter {
            let (key, value) = entry_res.map_err(|e| PersistenceError::Database(e.to_string()))?;
            let val_slice = value.value();
            if val_slice.is_empty() {
                continue;
            }
            let qos_byte = val_slice[0];
            let qos = match qos_byte {
                0 => QoS::AtMostOnce,
                1 => QoS::AtLeastOnce,
                2 => QoS::ExactlyOnce,
                _ => QoS::AtMostOnce,
            };
            let payload = Bytes::copy_from_slice(&val_slice[1..]);
            results.push(StoredRetainedMessage {
                topic: key.value().to_string(),
                payload,
                qos,
            });
        }

        Ok(results)
    }

    fn save_session(&self, session: &StoredSession) -> Result<(), PersistenceError> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(SESSIONS_TABLE)
                .map_err(|e| PersistenceError::Database(e.to_string()))?;

            let mut encoded = Vec::new();
            let count = session.subscriptions.len() as u16;
            encoded.extend_from_slice(&count.to_be_bytes());

            for (topic, qos) in &session.subscriptions {
                let topic_bytes = topic.as_bytes();
                let topic_len = topic_bytes.len() as u16;
                encoded.extend_from_slice(&topic_len.to_be_bytes());
                encoded.extend_from_slice(topic_bytes);
                encoded.push(*qos as u8);
            }

            table
                .insert(session.client_id.as_str(), encoded.as_slice())
                .map_err(|e| PersistenceError::Database(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        Ok(())
    }

    fn delete_session(&self, client_id: &str) -> Result<(), PersistenceError> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        {
            let mut table = write_txn
                .open_table(SESSIONS_TABLE)
                .map_err(|e| PersistenceError::Database(e.to_string()))?;
            table
                .remove(client_id)
                .map_err(|e| PersistenceError::Database(e.to_string()))?;
        }
        write_txn
            .commit()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        Ok(())
    }

    fn load_all_sessions(&self) -> Result<Vec<StoredSession>, PersistenceError> {
        let read_txn = self
            .db
            .begin_read()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;
        let table = read_txn
            .open_table(SESSIONS_TABLE)
            .map_err(|e| PersistenceError::Database(e.to_string()))?;

        let mut results = Vec::new();
        let iter = table
            .iter()
            .map_err(|e| PersistenceError::Database(e.to_string()))?;

        for entry_res in iter {
            let (key, value) = entry_res.map_err(|e| PersistenceError::Database(e.to_string()))?;
            let slice = value.value();
            if slice.len() < 2 {
                continue;
            }

            let count = u16::from_be_bytes([slice[0], slice[1]]) as usize;
            let mut offset = 2;
            let mut subs = HashMap::new();

            for _ in 0..count {
                if offset + 2 > slice.len() {
                    break;
                }
                let topic_len = u16::from_be_bytes([slice[offset], slice[offset + 1]]) as usize;
                offset += 2;
                if offset + topic_len + 1 > slice.len() {
                    break;
                }
                if let Ok(topic) = std::str::from_utf8(&slice[offset..offset + topic_len]) {
                    let qos_byte = slice[offset + topic_len];
                    let qos = match qos_byte {
                        0 => QoS::AtMostOnce,
                        1 => QoS::AtLeastOnce,
                        2 => QoS::ExactlyOnce,
                        _ => QoS::AtMostOnce,
                    };
                    subs.insert(topic.to_string(), qos);
                }
                offset += topic_len + 1;
            }

            results.push(StoredSession {
                client_id: key.value().to_string(),
                subscriptions: subs,
            });
        }

        Ok(results)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::NamedTempFile;

    #[test]
    fn test_redb_retained_and_sessions() {
        let temp_file = NamedTempFile::new().unwrap();
        let store = RedbPersistenceStore::open(temp_file.path()).unwrap();

        // 1. Test Retained Messages
        let msg = StoredRetainedMessage {
            topic: "sensors/temp".to_string(),
            payload: Bytes::from_static(b"25.4"),
            qos: QoS::AtLeastOnce,
        };
        store.save_retained(&msg).unwrap();

        let loaded = store.load_all_retained().unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].topic, "sensors/temp");
        assert_eq!(loaded[0].payload.as_ref(), b"25.4");
        assert_eq!(loaded[0].qos, QoS::AtLeastOnce);

        // Delete retained
        store.delete_retained("sensors/temp").unwrap();
        let loaded_empty = store.load_all_retained().unwrap();
        assert_eq!(loaded_empty.len(), 0);

        // 2. Test Sessions
        let mut subs = HashMap::new();
        subs.insert("home/+".to_string(), QoS::AtMostOnce);
        subs.insert("alarm/#".to_string(), QoS::ExactlyOnce);

        let session = StoredSession {
            client_id: "client123".to_string(),
            subscriptions: subs,
        };
        store.save_session(&session).unwrap();

        let loaded_sessions = store.load_all_sessions().unwrap();
        assert_eq!(loaded_sessions.len(), 1);
        assert_eq!(loaded_sessions[0].client_id, "client123");
        assert_eq!(
            loaded_sessions[0].subscriptions.get("home/+"),
            Some(&QoS::AtMostOnce)
        );
        assert_eq!(
            loaded_sessions[0].subscriptions.get("alarm/#"),
            Some(&QoS::ExactlyOnce)
        );

        // Delete session
        store.delete_session("client123").unwrap();
        let loaded_sessions_empty = store.load_all_sessions().unwrap();
        assert_eq!(loaded_sessions_empty.len(), 0);
    }
}
