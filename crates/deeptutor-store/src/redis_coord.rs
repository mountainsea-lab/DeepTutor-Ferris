//! Native Rust `M-15` async Redis RESP2 TCP client & multi-worker turn-lease coordinator
//! matching `deeptutor/runtime/coordination/redis.py`.

use std::time::Duration;

use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

#[derive(Debug, Error)]
pub enum RedisError {
    #[error("Invalid Redis URL: {0}")]
    InvalidUrl(String),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Redis protocol error: {0}")]
    Protocol(String),
    #[error("Redis server error: {0}")]
    Server(String),
    #[error("Connection timed out")]
    Timeout,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedisConfig {
    pub host: String,
    pub port: u16,
    pub password: Option<String>,
    pub db: Option<u32>,
}

impl RedisConfig {
    /// Parse `redis://[:password@]host[:port][/db]`.
    pub fn parse_url(raw: &str) -> Result<Self, RedisError> {
        let rest = raw
            .trim()
            .strip_prefix("redis://")
            .ok_or_else(|| RedisError::InvalidUrl("URL must start with redis://".into()))?;
        let (auth_part, host_path) = match rest.rsplit_once('@') {
            Some((a, b)) => (Some(a), b),
            None => (None, rest),
        };
        let password = auth_part.and_then(|a| {
            let p = a.split_once(':').map(|(_, pw)| pw).unwrap_or(a);
            if p.is_empty() {
                None
            } else {
                Some(p.to_string())
            }
        });
        let (host_port, db_part) = match host_path.split_once('/') {
            Some((hp, db)) => (hp, Some(db)),
            None => (host_path, None),
        };
        let (host, port) = match host_port.rsplit_once(':') {
            Some((h, p)) => (
                h.to_string(),
                p.parse::<u16>()
                    .map_err(|_| RedisError::InvalidUrl(format!("Invalid port: {p}")))?,
            ),
            None => (host_port.to_string(), 6379),
        };
        if host.is_empty() {
            return Err(RedisError::InvalidUrl("Empty host".into()));
        }
        let db = match db_part {
            Some(d) if !d.is_empty() => Some(
                d.parse::<u32>()
                    .map_err(|_| RedisError::InvalidUrl(format!("Invalid db index: {d}")))?,
            ),
            _ => None,
        };
        Ok(Self {
            host,
            port,
            password,
            db,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespValue {
    SimpleString(String),
    Integer(i64),
    BulkString(Vec<u8>),
    Null,
    Array(Vec<RespValue>),
}

impl RespValue {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::SimpleString(s) => Some(s.as_str()),
            Self::BulkString(b) => std::str::from_utf8(b).ok(),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Integer(n) => Some(*n),
            Self::BulkString(b) => std::str::from_utf8(b).ok()?.parse().ok(),
            Self::SimpleString(s) => s.parse().ok(),
            _ => None,
        }
    }
}

fn encode_resp_command(args: &[&str]) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
    for arg in args {
        buf.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        buf.extend_from_slice(arg.as_bytes());
        buf.extend_from_slice(b"\r\n");
    }
    buf
}

fn read_resp_value<'a>(
    reader: &'a mut BufReader<tokio::net::tcp::ReadHalf<'_>>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<RespValue, RedisError>> + Send + 'a>>
{
    Box::pin(async move {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await?;
        if n == 0 {
            return Err(RedisError::Protocol("Unexpected EOF".into()));
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        let Some(first) = trimmed.as_bytes().first().copied() else {
            return Err(RedisError::Protocol("Empty RESP line".into()));
        };
        let rest = &trimmed[1..];
        match first {
            b'+' => Ok(RespValue::SimpleString(rest.to_string())),
            b'-' => Err(RedisError::Server(rest.to_string())),
            b':' => rest
                .parse::<i64>()
                .map(RespValue::Integer)
                .map_err(|_| RedisError::Protocol(format!("Invalid integer: {rest}"))),
            b'$' => {
                let len: i64 = rest
                    .parse()
                    .map_err(|_| RedisError::Protocol(format!("Invalid bulk len: {rest}")))?;
                if len < 0 {
                    return Ok(RespValue::Null);
                }
                let mut data = vec![0u8; len as usize];
                reader.read_exact(&mut data).await?;
                let mut crlf = [0u8; 2];
                reader.read_exact(&mut crlf).await?;
                Ok(RespValue::BulkString(data))
            }
            b'*' => {
                let count: i64 = rest
                    .parse()
                    .map_err(|_| RedisError::Protocol(format!("Invalid array len: {rest}")))?;
                if count < 0 {
                    return Ok(RespValue::Null);
                }
                let mut items = Vec::with_capacity(count as usize);
                for _ in 0..count {
                    items.push(read_resp_value(reader).await?);
                }
                Ok(RespValue::Array(items))
            }
            other => Err(RedisError::Protocol(format!(
                "Unsupported RESP prefix byte: {}",
                other as char
            ))),
        }
    })
}

/// Pure-Rust async RESP2 Redis coordinator for multi-worker turn leases & health checks.
#[derive(Debug, Clone)]
pub struct RedisCoordinator {
    config: RedisConfig,
    prefix: String,
    timeout: Duration,
}

#[derive(Debug, Clone)]
pub struct TurnLease {
    pub turn_id: String,
    pub session_id: String,
    pub owner_id: String,
    pub fencing_token: i64,
}

impl RedisCoordinator {
    pub fn from_url(url: &str, prefix: impl Into<String>) -> Result<Self, RedisError> {
        Ok(Self {
            config: RedisConfig::parse_url(url)?,
            prefix: prefix.into(),
            timeout: Duration::from_secs(5),
        })
    }

    pub async fn command(&self, args: &[&str]) -> Result<RespValue, RedisError> {
        let addr = format!("{}:{}", self.config.host, self.config.port);
        let mut stream = tokio::time::timeout(self.timeout, TcpStream::connect(&addr))
            .await
            .map_err(|_| RedisError::Timeout)??;
        let (read_half, mut write_half) = stream.split();
        let mut reader = BufReader::new(read_half);

        if let Some(ref pw) = self.config.password {
            write_half
                .write_all(&encode_resp_command(&["AUTH", pw]))
                .await?;
            let _ = read_resp_value(&mut reader).await?;
        }
        if let Some(db) = self.config.db {
            let db_s = db.to_string();
            write_half
                .write_all(&encode_resp_command(&["SELECT", &db_s]))
                .await?;
            let _ = read_resp_value(&mut reader).await?;
        }

        write_half.write_all(&encode_resp_command(args)).await?;
        write_half.flush().await?;
        tokio::time::timeout(self.timeout, read_resp_value(&mut reader))
            .await
            .map_err(|_| RedisError::Timeout)?
    }

    pub async fn health(&self) -> bool {
        matches!(
            self.command(&["PING"]).await,
            Ok(RespValue::SimpleString(ref s)) if s.eq_ignore_ascii_case("PONG")
        )
    }

    /// Acquire a per-session distributed turn lease with a monotonic fencing token.
    pub async fn acquire_turn_lease(
        &self,
        session_id: &str,
        turn_id: &str,
        owner_id: &str,
        ttl_ms: u64,
    ) -> Result<Option<TurnLease>, RedisError> {
        let sess_key = format!("{}:session:{session_id}:lease", self.prefix);
        let fence_key = format!("{}:fence", self.prefix);
        let ttl_str = ttl_ms.max(1000).to_string();
        let val = format!("{turn_id}|{owner_id}");
        let set_resp = self
            .command(&["SET", &sess_key, &val, "PX", &ttl_str, "NX"])
            .await?;
        if set_resp == RespValue::Null {
            return Ok(None);
        }
        let token = self
            .command(&["INCR", &fence_key])
            .await?
            .as_i64()
            .unwrap_or(1);
        Ok(Some(TurnLease {
            turn_id: turn_id.to_string(),
            session_id: session_id.to_string(),
            owner_id: owner_id.to_string(),
            fencing_token: token,
        }))
    }

    pub async fn release_turn_lease(&self, session_id: &str) -> Result<bool, RedisError> {
        let sess_key = format!("{}:session:{session_id}:lease", self.prefix);
        let deleted = self
            .command(&["DEL", &sess_key])
            .await?
            .as_i64()
            .unwrap_or(0);
        Ok(deleted > 0)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn exercises_m15_pure_rust_resp2_redis_coordinator() {
        let cfg = RedisConfig::parse_url("redis://:secret@127.0.0.1:6380/2").unwrap();
        assert_eq!(cfg.password.as_deref(), Some("secret"));
        assert_eq!(cfg.port, 6380);
        assert_eq!(cfg.db, Some(2));

        // Minimal in-memory mock RESP2 server
        let kv: Arc<Mutex<HashMap<String, String>>> = Arc::new(Mutex::new(HashMap::new()));
        let counter: Arc<Mutex<i64>> = Arc::new(Mutex::new(0));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let kv_srv = kv.clone();
        let ctr_srv = counter.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let kv_c = kv_srv.clone();
                let ctr_c = ctr_srv.clone();
                tokio::spawn(async move {
                    let (r, mut w) = sock.split();
                    let mut reader = BufReader::new(r);
                    while let Ok(RespValue::Array(items)) = read_resp_value(&mut reader).await {
                        let cmd = items
                            .first()
                            .and_then(RespValue::as_str)
                            .unwrap_or("")
                            .to_ascii_uppercase();
                        let reply: Vec<u8> = match cmd.as_str() {
                            "PING" => b"+PONG\r\n".to_vec(),
                            "SET" => {
                                let key = items[1].as_str().unwrap_or("").to_string();
                                let val = items[2].as_str().unwrap_or("").to_string();
                                let nx = items.iter().any(|v| v.as_str() == Some("NX"));
                                let mut map = kv_c.lock().unwrap();
                                if nx && map.contains_key(&key) {
                                    b"$-1\r\n".to_vec()
                                } else {
                                    map.insert(key, val);
                                    b"+OK\r\n".to_vec()
                                }
                            }
                            "INCR" => {
                                let mut c = ctr_c.lock().unwrap();
                                *c += 1;
                                format!(":{}\r\n", *c).into_bytes()
                            }
                            "DEL" => {
                                let key = items[1].as_str().unwrap_or("");
                                let removed = kv_c.lock().unwrap().remove(key).is_some();
                                format!(":{}\r\n", i32::from(removed)).into_bytes()
                            }
                            _ => b"+OK\r\n".to_vec(),
                        };
                        if w.write_all(&reply).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });

        let coord = RedisCoordinator::from_url(&format!("redis://{addr}"), "dt").unwrap();
        assert!(coord.health().await);

        let lease1 = coord
            .acquire_turn_lease("s1", "t1", "worker_a", 5000)
            .await
            .unwrap()
            .expect("first lease must succeed");
        assert_eq!(lease1.fencing_token, 1);

        // Concurrent acquisition on same session must return None (NX lock held)
        let conflict = coord
            .acquire_turn_lease("s1", "t2", "worker_b", 5000)
            .await
            .unwrap();
        assert!(conflict.is_none());

        assert!(coord.release_turn_lease("s1").await.unwrap());
        let lease2 = coord
            .acquire_turn_lease("s1", "t2", "worker_b", 5000)
            .await
            .unwrap()
            .expect("second lease after release must succeed");
        assert_eq!(lease2.fencing_token, 2);
    }
}
