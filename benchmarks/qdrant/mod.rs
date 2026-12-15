/*! Dockerized Qdrant lifecycle, batch uploader, and vector/hybrid query adapter. */

use crate::cleanup;
use crate::model::{io, protocol};
use coordinator_types::Result;
use serde_json::{Value, json};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const IMAGE: &str = "qdrant/qdrant:v1.13.6";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(1800);
const UPSERT_BATCH_SIZE: usize = 8_192;

/**
 * Isolated Dockerized Qdrant benchmark adapter backed by a persistent Docker volume.
 *
 * Supports warm repeated queries and cold container restarts over the same persistent storage
 * volume, plus container memory inspection via `docker stats`.
 */
pub struct Qdrant {
    agent: ureq::Agent,
    base_url: String,
    port: u16,
    temporary: PathBuf,
    container: String,
    volume: String,
    restart_index: u64,
    version: String,
}

impl Qdrant {
    /**
     * Launch an isolated `qdrant/qdrant:v1.13.6` container on `127.0.0.1:<port>` backed by a
     * dedicated Docker volume and wait until the REST API reports healthy.
     *
     * # Errors
     *
     * Returns an I/O or protocol error if Docker fails to start the container or Qdrant does not
     * become ready within 60 seconds.
     */
    pub fn start(temporary: &Path, port: u16) -> Result<Self> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| io(error.to_string()))?
            .as_nanos();
        let base_name = format!(
            "coordinator-benchmark-qdrant-{}-{nonce}",
            std::process::id()
        );
        let volume = format!("{base_name}-data");
        let container = format!("{base_name}-0");
        spawn_container(temporary, &container, &volume, port)?;
        cleanup::docker(container.clone(), volume.clone());

        let config = ureq::Agent::config_builder()
            .proxy(None)
            .http_status_as_error(false)
            .max_redirects(0)
            .timeout_connect(Some(Duration::from_secs(5)))
            .timeout_recv_response(Some(REQUEST_TIMEOUT))
            .timeout_per_read(Some(REQUEST_TIMEOUT))
            .build();
        let agent = ureq::Agent::new_with_config(config);
        let base_url = format!("http://127.0.0.1:{port}");
        let version = wait_ready(&agent, &base_url)?;
        Ok(Self {
            agent,
            base_url,
            port,
            temporary: temporary.to_path_buf(),
            container,
            volume,
            restart_index: 0,
            version,
        })
    }

    /** Return the server version reported by Qdrant's root endpoint. */
    pub fn version(&self) -> &str {
        &self.version
    }

    /**
     * Restart the Qdrant container over the same persistent Docker volume for cold-cache runs.
     *
     * # Errors
     *
     * Returns an error if the restarted container fails to start or become ready.
     */
    pub fn restart(&mut self) -> Result<()> {
        remove_container(&self.container);
        cleanup::docker_container_removed(&self.container);
        self.restart_index += 1;
        let prefix = self.volume.strip_suffix("-data").unwrap_or(&self.volume);
        let container = format!("{prefix}-{}", self.restart_index);
        spawn_container(&self.temporary, &container, &self.volume, self.port)?;
        cleanup::docker_container(container.clone());
        self.container = container;
        let _ = wait_ready(&self.agent, &self.base_url)?;
        Ok(())
    }

    /** Stop and remove the active Qdrant container cleanly (volume stays registered for final cleanup). */
    pub fn stop(self) {
        remove_container(&self.container);
        cleanup::docker_container_removed(&self.container);
    }

    /**
     * Create a dense-vector collection with cosine distance and wait until creation finishes.
     *
     * # Errors
     *
     * Returns a protocol error if Qdrant rejects the collection creation request.
     */
    pub fn create_vector_collection(
        &self,
        name: &str,
        dimensions: usize,
        segments: usize,
    ) -> Result<()> {
        let _ = self.request("DELETE", &format!("/collections/{name}"), None);
        let body = json!({
            "vectors": {
                "size": dimensions,
                "distance": "Cosine"
            },
            "optimizers_config": {
                "default_segment_number": segments,
                "indexing_threshold": 1000
            }
        });
        self.request("PUT", &format!("/collections/{name}"), Some(&body))?;
        Ok(())
    }

    /**
     * Create a hybrid collection with a named dense cosine vector (`dense`) and an IDF-weighted
     * sparse BM25 vector (`bm25`).
     *
     * # Errors
     *
     * Returns a protocol error if Qdrant rejects the collection creation request.
     */
    pub fn create_hybrid_collection(
        &self,
        name: &str,
        dimensions: usize,
        segments: usize,
    ) -> Result<()> {
        let _ = self.request("DELETE", &format!("/collections/{name}"), None);
        let body = json!({
            "vectors": {
                "dense": {
                    "size": dimensions,
                    "distance": "Cosine"
                }
            },
            "sparse_vectors": {
                "bm25": {
                    "modifier": "idf"
                }
            },
            "optimizers_config": {
                "default_segment_number": segments,
                "indexing_threshold": 1000
            }
        });
        self.request("PUT", &format!("/collections/{name}"), Some(&body))?;
        Ok(())
    }

    /** Create an integer payload index on `field_name` in `collection`. */
    pub fn create_integer_index(&self, collection: &str, field_name: &str) -> Result<()> {
        let body = json!({
            "field_name": field_name,
            "field_schema": "integer"
        });
        self.request(
            "PUT",
            &format!("/collections/{collection}/index?wait=true"),
            Some(&body),
        )?;
        Ok(())
    }

    /** Create a full-text word-tokenized payload index on `field_name` in `collection`. */
    pub fn create_text_index(&self, collection: &str, field_name: &str) -> Result<()> {
        let body = json!({
            "field_name": field_name,
            "field_schema": {
                "type": "text",
                "tokenizer": "word",
                "lowercase": true
            }
        });
        self.request(
            "PUT",
            &format!("/collections/{collection}/index?wait=true"),
            Some(&body),
        )?;
        Ok(())
    }

    /**
     * Upload deterministic dense points into `collection` in columnar batches, then wait for
     * Qdrant optimizers to finish indexing (`status == "green"`).
     *
     * # Errors
     *
     * Returns an error if any batch upsert fails or the collection does not become green.
     */
    pub fn upsert_dense_points(
        &self,
        collection: &str,
        rows: u64,
        mut build_point: impl FnMut(u64) -> (u64, Vec<f32>, Value),
    ) -> Result<()> {
        let mut ids = Vec::with_capacity(UPSERT_BATCH_SIZE);
        let mut vectors = Vec::with_capacity(UPSERT_BATCH_SIZE);
        let mut payloads = Vec::with_capacity(UPSERT_BATCH_SIZE);
        let mut start = 0u64;
        while start < rows {
            let end = (start + UPSERT_BATCH_SIZE as u64).min(rows);
            ids.clear();
            vectors.clear();
            payloads.clear();
            for row in start..end {
                let (id, vector, payload) = build_point(row);
                ids.push(id);
                vectors.push(vector);
                payloads.push(payload);
            }
            let body = json!({
                "batch": {
                    "ids": ids,
                    "vectors": vectors,
                    "payloads": payloads
                }
            });
            self.request(
                "PUT",
                &format!("/collections/{collection}/points?wait=false"),
                Some(&body),
            )?;
            if rows >= 100_000 && (end == rows || end.is_multiple_of(100_000)) {
                println!("  Loaded {end}/{rows} vectors into Qdrant ({collection})...");
            }
            start = end;
        }
        self.wait_collection_green(collection, rows)
    }

    /**
     * Upload deterministic hybrid (dense + sparse BM25) points into `collection` in columnar
     * batches, then wait for Qdrant optimizers to finish indexing (`status == "green"`).
     *
     * # Errors
     *
     * Returns an error if any batch upsert fails or the collection does not become green.
     */
    pub fn upsert_hybrid_points(
        &self,
        collection: &str,
        rows: u64,
        mut build_point: impl FnMut(u64) -> (u64, Vec<f32>, Vec<u32>, Vec<f32>, Value),
    ) -> Result<()> {
        let mut ids = Vec::with_capacity(UPSERT_BATCH_SIZE);
        let mut dense_vectors = Vec::with_capacity(UPSERT_BATCH_SIZE);
        let mut sparse_vectors = Vec::with_capacity(UPSERT_BATCH_SIZE);
        let mut payloads = Vec::with_capacity(UPSERT_BATCH_SIZE);
        let mut start = 0u64;
        while start < rows {
            let end = (start + UPSERT_BATCH_SIZE as u64).min(rows);
            ids.clear();
            dense_vectors.clear();
            sparse_vectors.clear();
            payloads.clear();
            for row in start..end {
                let (id, dense, indices, values, payload) = build_point(row);
                ids.push(id);
                dense_vectors.push(dense);
                sparse_vectors.push(json!({ "indices": indices, "values": values }));
                payloads.push(payload);
            }
            let body = json!({
                "batch": {
                    "ids": ids,
                    "vectors": {
                        "dense": dense_vectors,
                        "bm25": sparse_vectors
                    },
                    "payloads": payloads
                }
            });
            self.request(
                "PUT",
                &format!("/collections/{collection}/points?wait=false"),
                Some(&body),
            )?;
            if rows >= 100_000 && (end == rows || end.is_multiple_of(100_000)) {
                println!("  Loaded {end}/{rows} hybrid documents into Qdrant ({collection})...");
            }
            start = end;
        }
        self.wait_collection_green(collection, rows)
    }

    /** Wait until a collection reports `status == "green"` and has all `expected_rows` points. */
    pub fn wait_collection_green(&self, collection: &str, expected_rows: u64) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(1800);
        while Instant::now() < deadline {
            let response = self.request("GET", &format!("/collections/{collection}"), None)?;
            let result = response.get("result");
            let status = result
                .and_then(|value| value.get("status"))
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let points = result
                .and_then(|value| value.get("points_count"))
                .and_then(Value::as_u64)
                .unwrap_or(0);
            if status == "green" && points == expected_rows {
                return Ok(());
            }
            thread::sleep(Duration::from_millis(200));
        }
        Err(io(format!(
            "Qdrant collection {collection} did not become green with {expected_rows} points"
        )))
    }

    /**
     * Execute a timed Qdrant `/collections/{collection}/points/query` request and return
     * `(returned_point_ids, elapsed_ms)`.
     *
     * # Errors
     *
     * Returns an I/O or protocol error if Qdrant rejects the query or returns malformed point IDs.
     */
    pub fn query_ids(&self, collection: &str, body: &Value) -> Result<(Vec<u64>, f64)> {
        let payload = serde_json::to_vec(body)
            .map_err(|error| protocol(format!("Cannot encode Qdrant query body: {error}")))?;
        let url = format!("{}/collections/{collection}/points/query", self.base_url);
        let started = Instant::now();
        let mut response = self
            .agent
            .post(&url)
            .header("Content-Type", "application/json")
            .send(&payload)
            .map_err(|error| io(format!("Qdrant query failed: {error}")))?;
        let status = response.status();
        let mut bytes = Vec::new();
        response
            .body_mut()
            .as_reader()
            .read_to_end(&mut bytes)
            .map_err(|error| io(format!("Cannot read Qdrant query response: {error}")))?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;

        if !status.is_success() {
            return Err(protocol(format!(
                "Qdrant query returned HTTP {status}: {}",
                String::from_utf8_lossy(&bytes).trim()
            )));
        }
        let parsed: Value = serde_json::from_slice(&bytes)
            .map_err(|error| protocol(format!("Qdrant query returned invalid JSON: {error}")))?;
        let points = parsed
            .get("result")
            .and_then(|result| result.get("points"))
            .and_then(Value::as_array)
            .ok_or_else(|| protocol("Qdrant query response missing result.points"))?;
        let mut ids = Vec::with_capacity(points.len());
        for point in points {
            let id = point
                .get("id")
                .and_then(Value::as_u64)
                .ok_or_else(|| protocol("Qdrant query point missing numeric id"))?;
            ids.push(id);
        }
        Ok((ids, elapsed_ms))
    }

    /**
     * Read the current container resident memory size in bytes using `docker stats --no-stream`.
     *
     * # Errors
     *
     * Returns an I/O or protocol error if `docker stats` fails or reports an unparseable size.
     */
    pub fn process_memory_bytes(&self) -> Result<u64> {
        let output = Command::new("docker")
            .args([
                "stats",
                "--no-stream",
                "--format",
                "{{.MemUsage}}",
                &self.container,
            ])
            .output()
            .map_err(|error| io(format!("Cannot read Qdrant container memory: {error}")))?;
        if !output.status.success() {
            return Err(io("Cannot read Qdrant container memory via docker stats"));
        }
        let text = String::from_utf8_lossy(&output.stdout);
        let used = text.trim().split('/').next().unwrap_or_default().trim();
        parse_docker_memory(used)
            .ok_or_else(|| protocol(format!("Invalid Qdrant docker stats memory size: {used}")))
    }

    fn request(&self, method: &str, path: &str, body: Option<&Value>) -> Result<Value> {
        let url = format!("{}{path}", self.base_url);
        let response = match method {
            "GET" => self.agent.get(&url).call(),
            "DELETE" => self.agent.delete(&url).call(),
            "PUT" => {
                let bytes = match body {
                    Some(value) => serde_json::to_vec(value).map_err(|error| {
                        protocol(format!("Cannot encode Qdrant PUT JSON: {error}"))
                    })?,
                    None => Vec::new(),
                };
                self.agent
                    .put(&url)
                    .header("Content-Type", "application/json")
                    .send(&bytes)
            }
            "POST" => {
                let bytes = match body {
                    Some(value) => serde_json::to_vec(value).map_err(|error| {
                        protocol(format!("Cannot encode Qdrant POST JSON: {error}"))
                    })?,
                    None => Vec::new(),
                };
                self.agent
                    .post(&url)
                    .header("Content-Type", "application/json")
                    .send(&bytes)
            }
            other => return Err(protocol(format!("Unsupported HTTP method {other}"))),
        };
        let mut response =
            response.map_err(|error| io(format!("Qdrant {method} {path} failed: {error}")))?;
        let status = response.status();
        let mut bytes = Vec::new();
        response
            .body_mut()
            .as_reader()
            .read_to_end(&mut bytes)
            .map_err(|error| io(format!("Cannot read Qdrant response for {path}: {error}")))?;
        if !status.is_success() {
            return Err(protocol(format!(
                "Qdrant {method} {path} returned HTTP {status}: {}",
                String::from_utf8_lossy(&bytes).trim()
            )));
        }
        serde_json::from_slice(&bytes)
            .map_err(|error| protocol(format!("Qdrant {path} returned invalid JSON: {error}")))
    }
}

fn spawn_container(temporary: &Path, container: &str, volume: &str, port: u16) -> Result<()> {
    let docker = Command::new("docker")
        .args([
            "run",
            "--detach",
            "--rm",
            "--name",
            container,
            "--publish",
            &format!("127.0.0.1:{port}:6333"),
            "--volume",
            &format!("{volume}:/qdrant/storage"),
            "--env",
            "QDRANT__TELEMETRY_DISABLED=true",
            IMAGE,
        ])
        .current_dir(temporary)
        .output()
        .map_err(|error| io(format!("Cannot run Docker: {error}")))?;
    if !docker.status.success() {
        return Err(io(format!(
            "Cannot start Qdrant container: {}",
            String::from_utf8_lossy(&docker.stderr).trim()
        )));
    }
    Ok(())
}

fn remove_container(container: &str) {
    let _ = Command::new("docker")
        .args(["rm", "--force", container])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

fn wait_ready(agent: &ureq::Agent, base_url: &str) -> Result<String> {
    let url = format!("{base_url}/");
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if let Ok(mut response) = agent.get(&url).call()
            && response.status().is_success()
        {
            let mut bytes = Vec::new();
            if response
                .body_mut()
                .as_reader()
                .read_to_end(&mut bytes)
                .is_ok()
                && let Ok(body) = serde_json::from_slice::<Value>(&bytes)
                && let Some(version) = body.get("version").and_then(Value::as_str)
            {
                return Ok(version.to_owned());
            }
        }
        thread::sleep(Duration::from_millis(100));
    }
    Err(io("Qdrant did not become ready within 60 seconds"))
}

fn parse_docker_memory(text: &str) -> Option<u64> {
    let split = text
        .find(|character: char| !character.is_ascii_digit() && character != '.')
        .unwrap_or(text.len());
    let number: f64 = text[..split].trim().parse().ok()?;
    let unit = text[split..].trim();
    let multiplier = match unit {
        "B" | "" => 1.0,
        "KiB" | "kB" | "KB" => 1024.0,
        "MiB" | "MB" => 1024.0 * 1024.0,
        "GiB" | "GB" => 1024.0 * 1024.0 * 1024.0,
        "TiB" | "TB" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        _ => return None,
    };
    Some((number * multiplier).round() as u64)
}
