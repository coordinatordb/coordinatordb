/*! Minimal persistent HTTP transport shared by every database adapter. */

use crate::model::{io, protocol};
use coordinator_types::Result;
use serde_json::Value;
use std::io::Read;
use std::time::Duration;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(1800);

#[derive(Clone)]
pub struct HttpClient {
    agent: ureq::Agent,
    base_url: String,
    parameters: Option<String>,
    json_format: &'static str,
}

impl HttpClient {
    /**
     * Create a loopback HTTP client with timeouts large enough for 100M-row queries and
     * chunked CSV inserts.
     */
    pub fn new(port: u16, parameters: Option<&str>, json_format: &'static str) -> Self {
        let config = ureq::Agent::config_builder()
            .proxy(None)
            .http_status_as_error(false)
            .max_redirects(0)
            .timeout_connect(Some(Duration::from_secs(5)))
            .timeout_recv_response(Some(REQUEST_TIMEOUT))
            .timeout_per_read(Some(REQUEST_TIMEOUT))
            .build();
        Self {
            agent: ureq::Agent::new_with_config(config),
            base_url: format!("http://127.0.0.1:{port}/"),
            parameters: parameters.map(str::to_owned),
            json_format,
        }
    }

    pub fn health(&self) -> Result<bool> {
        let url = format!("{}ping", self.base_url);
        let response = self.agent.get(&url).call();
        Ok(response.is_ok_and(|response| response.status().is_success()))
    }

    pub fn sql(&self, sql: &str) -> Result<Vec<u8>> {
        self.post(sql.as_bytes())
    }

    pub fn json(&self, sql: &str) -> Result<Vec<Value>> {
        let bytes = self.sql(&format!("{sql} FORMAT {}", self.json_format))?;
        parse_json_lines(&bytes)
    }

    pub fn insert_csv(&self, table: &str, csv: Vec<u8>) -> Result<()> {
        let mut body = format!("INSERT INTO {table} FORMAT CSV\n").into_bytes();
        body.extend(csv);
        self.post(&body).map(|_| ())
    }

    /**
     * Send a pre-built `INSERT INTO <table> FORMAT CSV\n...` payload without copying its buffer.
     *
     * # Errors
     *
     * Returns an I/O or protocol error if the server rejects or aborts the HTTP request.
     */
    pub fn insert_csv_statement(&self, body: &[u8]) -> Result<()> {
        self.post(body).map(|_| ())
    }

    fn post(&self, body: &[u8]) -> Result<Vec<u8>> {
        let url = match &self.parameters {
            Some(parameters) => format!("{}?{parameters}", self.base_url),
            None => self.base_url.clone(),
        };
        let mut response = self
            .agent
            .post(&url)
            .header("Content-Type", "text/plain; charset=utf-8")
            .send(body)
            .map_err(|error| io(format!("HTTP request to {} failed: {error}", self.base_url)))?;
        let status = response.status();
        let mut bytes = Vec::new();
        response
            .body_mut()
            .as_reader()
            .read_to_end(&mut bytes)
            .map_err(|error| {
                io(format!(
                    "Cannot read HTTP response from {}: {error}",
                    self.base_url
                ))
            })?;
        if !status.is_success() {
            return Err(protocol(format!(
                "{} returned HTTP {status}: {}",
                self.base_url,
                String::from_utf8_lossy(&bytes).trim()
            )));
        }
        Ok(bytes)
    }
}

pub fn parse_json_lines(bytes: &[u8]) -> Result<Vec<Value>> {
    let text = std::str::from_utf8(bytes)
        .map_err(|error| protocol(format!("json_lines response is not UTF-8: {error}")))?;
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| {
            serde_json::from_str(line)
                .map_err(|error| protocol(format!("Invalid json_lines row {line}: {error}")))
        })
        .collect()
}
