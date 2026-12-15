//! # Broker Authentication & Authorization (ACL) Hooks

/// Pluggable authentication and topic ACL policy for `mqtt-broker`.
pub trait BrokerAuth: Send + Sync {
    /// Validates client credentials on `CONNECT`.
    fn authenticate(
        &self,
        _client_id: &str,
        _username: Option<&str>,
        _password: Option<&str>,
    ) -> bool {
        true
    }

    /// Authorizes publishing to `topic`.
    fn authorize_publish(&self, _client_id: &str, _topic: &str) -> bool {
        true
    }

    /// Authorizes subscribing to `filter`.
    fn authorize_subscribe(&self, _client_id: &str, _filter: &str) -> bool {
        true
    }
}

/// Default permissive auth policy allowing all connections and topics.
#[derive(Debug, Default, Clone, Copy)]
pub struct AllowAllAuth;

impl BrokerAuth for AllowAllAuth {}
