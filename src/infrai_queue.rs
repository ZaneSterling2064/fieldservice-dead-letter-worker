use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::Value;
use std::{env, io::Write, process::Command, process::Stdio, thread, time::Duration};
use thiserror::Error;

const BASE_URL: &str = "https://api.infrai.cc";
const MAX_RATE_LIMIT_RETRIES: u32 = 4;

#[derive(Debug, Error)]
pub enum QueueClientError {
    #[error("INFRAI_API_KEY is required")]
    MissingApiKey,
    #[error("queue transport failed: {0}")]
    Transport(#[from] std::io::Error),
    #[error("queue request body could not be encoded: {0}")]
    Encode(#[from] serde_json::Error),
    #[error("queue response could not be decoded: {0}")]
    Decode(serde_json::Error),
    #[error("queue request rejected with HTTP {status}: {code}: {message}")]
    Rejected {
        status: u16,
        code: String,
        message: String,
    },
    #[error("queue transport returned HTTP {0}")]
    Http(u16),
}

#[derive(Debug, Deserialize)]
struct Envelope<T> {
    ok: bool,
    data: Option<T>,
    error: Option<ApiError>,
    #[allow(dead_code)]
    metadata: Option<Value>,
}

#[derive(Debug, Deserialize)]
struct ApiError {
    code: String,
    #[serde(default)]
    message: String,
}

#[derive(Debug, Serialize)]
struct ConsumeRequest<'a> {
    queue: &'a str,
    max_messages: u8,
    visibility_timeout: u32,
}

#[derive(Debug, Serialize)]
struct PublishRequest<'a, T> {
    queue: &'a str,
    payload: &'a T,
}

#[derive(Debug, Serialize)]
struct AckRequest<'a> {
    queue: &'a str,
    message_id: &'a str,
}

#[derive(Debug, Deserialize)]
pub struct QueueMessage<T> {
    pub message_id: String,
    pub payload: T,
}

#[derive(Debug, Deserialize)]
struct ConsumeData<T> {
    items: Vec<QueueMessage<T>>,
}

#[derive(Debug, Clone)]
pub struct InfraiQueue {
    api_key: String,
}

impl InfraiQueue {
    pub fn from_env() -> Result<Self, QueueClientError> {
        let api_key = env::var("INFRAI_API_KEY").map_err(|_| QueueClientError::MissingApiKey)?;
        Ok(Self { api_key })
    }

    pub async fn consume<T: DeserializeOwned>(
        &self,
        queue: &str,
        max_messages: u8,
        visibility_timeout: u32,
    ) -> Result<Vec<QueueMessage<T>>, QueueClientError> {
        let data: ConsumeData<T> = self
            .post(
                "/v1/queue/consume",
                &ConsumeRequest {
                    queue,
                    max_messages,
                    visibility_timeout,
                },
                None,
            )
            .await?;
        Ok(data.items)
    }

    pub async fn publish<T: Serialize>(
        &self,
        queue: &str,
        payload: &T,
        idempotency_key: &str,
    ) -> Result<Value, QueueClientError> {
        self.post(
            "/v1/queue/publish",
            &PublishRequest { queue, payload },
            Some(idempotency_key),
        )
        .await
    }

    pub async fn ack(&self, queue: &str, message_id: &str) -> Result<Value, QueueClientError> {
        self.post(
            "/v1/queue/ack",
            &AckRequest { queue, message_id },
            Some(&format!("ack-{message_id}")),
        )
        .await
    }

    async fn post<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
        idempotency_key: Option<&str>,
    ) -> Result<T, QueueClientError> {
        let mut retry = 0;
        loop {
            let encoded = serde_json::to_vec(body)?;
            let mut command = Command::new("curl");
            command
                .args([
                    "--silent",
                    "--show-error",
                    "--request",
                    "POST",
                    "--header",
                    "Content-Type: application/json",
                    "--header",
                    &format!("Authorization: Bearer {}", self.api_key),
                    "--data-binary",
                    "@-",
                    "--write-out",
                    "\n%{http_code}\n%{header_json}",
                    &format!("{BASE_URL}{path}"),
                ])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped());
            if let Some(key) = idempotency_key {
                command.args(["--header", &format!("Idempotency-Key: {key}")]);
            }

            let mut child = command.spawn()?;
            child
                .stdin
                .take()
                .expect("curl stdin is configured")
                .write_all(&encoded)?;
            let output = child.wait_with_output()?;
            if !output.status.success() {
                return Err(QueueClientError::Http(0));
            }
            let raw = String::from_utf8_lossy(&output.stdout);
            let mut sections = raw.rsplitn(3, '\n');
            let headers = sections.next().unwrap_or("{}");
            let status = sections
                .next()
                .and_then(|value| value.parse::<u16>().ok())
                .unwrap_or(0);
            let bytes = sections.next().unwrap_or("").as_bytes();
            let envelope: Envelope<T> =
                serde_json::from_slice(&bytes).map_err(QueueClientError::Decode)?;

            if status == 429 && retry < MAX_RATE_LIMIT_RETRIES {
                let retry_after = serde_json::from_str::<Value>(headers)
                    .ok()
                    .and_then(|map| map.get("retry-after").cloned())
                    .and_then(|values| values.get(0).cloned())
                    .and_then(|value| value.as_str().and_then(|text| text.parse::<u64>().ok()));
                let delay = retry_after.unwrap_or(1_u64 << retry);
                thread::sleep(Duration::from_secs(delay));
                retry += 1;
                continue;
            }

            if !envelope.ok {
                let error = envelope.error.unwrap_or(ApiError {
                    code: "UNKNOWN".to_owned(),
                    message: "request rejected".to_owned(),
                });
                return Err(QueueClientError::Rejected {
                    status,
                    code: error.code,
                    message: error.message,
                });
            }
            if status >= 500 {
                return Err(QueueClientError::Http(status));
            }
            return envelope.data.ok_or_else(|| QueueClientError::Rejected {
                status,
                code: "EMPTY_DATA".to_owned(),
                message: "successful response omitted data".to_owned(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ConsumeData, Envelope};

    #[test]
    fn decodes_consume_data_object() {
        let envelope: Envelope<ConsumeData<serde_json::Value>> =
            serde_json::from_value(serde_json::json!({
                "ok": true,
                "data": {
                    "items": [{"message_id": "msg-1", "payload": {"work_order_id": "wo-1"}}],
                    "next_cursor": null
                },
                "error": null,
                "metadata": null
            }))
            .expect("consume envelope should decode");

        let messages = envelope.data.expect("consume data should be present").items;
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].message_id, "msg-1");
    }
}
