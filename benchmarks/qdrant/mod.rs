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
        self.create_vector_collection_with_distance(name, dimensions, segments, "Cosine")
    }

    /** Create a dense-vector collection with an explicit distance metric (`Cosine`, `Dot`, `Euclid`). */
    pub fn create_vector_collection_with_distance(
        &self,
        name: &str,
        dimensions: usize,
        segments: usize,
        distance: &str,
    ) -> Result<()> {
        let _ = self.request("DELETE", &format!("/collections/{name}"), None);
        let body = json!({
            "vectors": {
                "size": dimensions,
                "distance": distance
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

    /** Create a half-precision (`float16`) cosine dense vector collection in Qdrant. */
    pub fn create_f16_vector_collection(
        &self,
        name: &str,
        dimensions: usize,
        segments: usize,
    ) -> Result<()> {
        let _ = self.request("DELETE", &format!("/collections/{name}"), None);
        let body = json!({
            "vectors": {
                "size": dimensions,
                "distance": "Cosine",
                "datatype": "float16"
            },
            "optimizers_config": {
                "default_segment_number": segments,
                "indexing_threshold": 1000
            }
        });
        self.request("PUT", &format!("/collections/{name}"), Some(&body))?;
        Ok(())
    }

    /** Execute a batch query (`/points/query/batch`) and return per-query ID lists + elapsed ms. */
    pub fn query_batch_ids(
        &self,
        collection: &str,
        searches: &[Value],
    ) -> Result<(Vec<Vec<u64>>, f64)> {
        let started = Instant::now();
        let body = json!({ "searches": searches });
        let response = self.request(
            "POST",
            &format!("/collections/{collection}/points/query/batch"),
            Some(&body),
        )?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        let results = response
            .get("result")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                protocol(format!("Qdrant query/batch returned no result: {response}"))
            })?;
        let mut all = Vec::with_capacity(results.len());
        for entry in results {
            let points = entry
                .get("points")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    protocol(format!("Qdrant query/batch entry missing points: {entry}"))
                })?;
            let mut ids = Vec::with_capacity(points.len());
            for p in points {
                if let Some(id) = p.get("id").and_then(Value::as_u64) {
                    ids.push(id);
                }
            }
            all.push(ids);
        }
        Ok((all, elapsed_ms))
    }

    /** Create a prefix-tokenized text payload index on `field_name` in `collection`. */
    pub fn create_prefix_text_index(&self, collection: &str, field_name: &str) -> Result<()> {
        let body = json!({
            "field_name": field_name,
            "field_schema": {
                "type": "text",
                "tokenizer": "prefix",
                "min_token_len": 2,
                "max_token_len": 24,
                "lowercase": false
            }
        });
        self.request(
            "PUT",
            &format!("/collections/{collection}/index?wait=true"),
            Some(&body),
        )?;
        Ok(())
    }

    /** Create a case-insensitive prefix-tokenized text payload index on `field_name`. */
    pub fn create_prefix_text_index_ci(&self, collection: &str, field_name: &str) -> Result<()> {
        let body = json!({
            "field_name": field_name,
            "field_schema": {
                "type": "text",
                "tokenizer": "prefix",
                "min_token_len": 2,
                "max_token_len": 24,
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

    /** Execute `/points/query` returning raw point objects (including payload) + elapsed ms. */
    pub fn query_points_raw(&self, collection: &str, body: &Value) -> Result<(Vec<Value>, f64)> {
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
            .and_then(|r| r.get("points"))
            .and_then(Value::as_array)
            .cloned()
            .ok_or_else(|| protocol("Qdrant query response missing result.points"))?;
        Ok((points, elapsed_ms))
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

    /** Create a keyword (exact string) payload index on `field_name` in `collection`. */
    pub fn create_keyword_index(&self, collection: &str, field_name: &str) -> Result<()> {
        let body = json!({
            "field_name": field_name,
            "field_schema": "keyword"
        });
        self.request(
            "PUT",
            &format!("/collections/{collection}/index?wait=true"),
            Some(&body),
        )?;
        Ok(())
    }

    /** Scroll points matching a payload filter (`/points/scroll`) and return point IDs + ms. */
    pub fn scroll_ids(&self, collection: &str, body: &Value) -> Result<(Vec<u64>, f64)> {
        let started = Instant::now();
        let response = self.request(
            "POST",
            &format!("/collections/{collection}/points/scroll"),
            Some(body),
        )?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        let points = response
            .get("result")
            .and_then(|r| r.get("points"))
            .and_then(Value::as_array)
            .ok_or_else(|| protocol(format!("Qdrant scroll returned no points: {response}")))?;
        let mut out = Vec::with_capacity(points.len());
        for p in points {
            if let Some(id) = p.get("id").and_then(Value::as_u64) {
                out.push(id);
            }
        }
        Ok((out, elapsed_ms))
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

    /** Create a float payload index on `field_name` in `collection`. */
    pub fn create_float_index(&self, collection: &str, field_name: &str) -> Result<()> {
        let body = json!({
            "field_name": field_name,
            "field_schema": "float"
        });
        self.request(
            "PUT",
            &format!("/collections/{collection}/index?wait=true"),
            Some(&body),
        )?;
        Ok(())
    }

    /** Create a uuid payload index on `field_name` in `collection`. */
    pub fn create_uuid_index(&self, collection: &str, field_name: &str) -> Result<()> {
        let body = json!({
            "field_name": field_name,
            "field_schema": "uuid"
        });
        self.request(
            "PUT",
            &format!("/collections/{collection}/index?wait=true"),
            Some(&body),
        )?;
        Ok(())
    }

    /** Create a bool payload index on `field_name` in `collection`. */
    pub fn create_bool_index(&self, collection: &str, field_name: &str) -> Result<()> {
        let body = json!({
            "field_name": field_name,
            "field_schema": "bool"
        });
        self.request(
            "PUT",
            &format!("/collections/{collection}/index?wait=true"),
            Some(&body),
        )?;
        Ok(())
    }

    /** Create a datetime payload index on `field_name` in `collection`. */
    pub fn create_datetime_index(&self, collection: &str, field_name: &str) -> Result<()> {
        let body = json!({
            "field_name": field_name,
            "field_schema": "datetime"
        });
        self.request(
            "PUT",
            &format!("/collections/{collection}/index?wait=true"),
            Some(&body),
        )?;
        Ok(())
    }

    /** Create a multi-vector collection with two named cosine vectors (`title` and `image`). */
    pub fn create_multivec_collection(
        &self,
        name: &str,
        title_dims: usize,
        image_dims: usize,
        segments: usize,
    ) -> Result<()> {
        let _ = self.request("DELETE", &format!("/collections/{name}"), None);
        let body = json!({
            "vectors": {
                "title": { "size": title_dims, "distance": "Cosine" },
                "image": { "size": image_dims, "distance": "Cosine" }
            },
            "optimizers_config": {
                "default_segment_number": segments,
                "indexing_threshold": 1000
            }
        });
        self.request("PUT", &format!("/collections/{name}"), Some(&body))?;
        Ok(())
    }

    /** Upload multi-vector points (`title` + `image`) in dynamically sized batches and wait until green. */
    pub fn upsert_multivec_points(
        &self,
        collection: &str,
        rows: u64,
        mut build_point: impl FnMut(u64) -> (u64, Vec<f32>, Vec<f32>, Value),
    ) -> Result<()> {
        let mut ids = Vec::new();
        let mut titles = Vec::new();
        let mut images = Vec::new();
        let mut payloads = Vec::new();
        let mut batch_size = 1_024u64;
        let mut start = 0u64;
        while start < rows {
            ids.clear();
            titles.clear();
            images.clear();
            payloads.clear();
            let end = (start + batch_size).min(rows);
            for row in start..end {
                let (id, tv, iv, payload) = build_point(row);
                if start == 0 && row == 0 {
                    let total_dims = (tv.len() + iv.len()).max(1);
                    batch_size = (400_000 / total_dims).clamp(128, UPSERT_BATCH_SIZE) as u64;
                }
                ids.push(id);
                titles.push(tv);
                images.push(iv);
                payloads.push(payload);
                if ids.len() as u64 >= batch_size {
                    break;
                }
            }
            let uploaded = ids.len() as u64;
            let body = json!({
                "batch": {
                    "ids": ids,
                    "vectors": {
                        "title": titles,
                        "image": images
                    },
                    "payloads": payloads
                }
            });
            self.request(
                "PUT",
                &format!("/collections/{collection}/points?wait=false"),
                Some(&body),
            )?;
            start += uploaded;
        }
        self.wait_collection_green(collection, rows)
    }

    /** Execute an exact filtered point count (`/points/count`) and return `(count, elapsed_ms)`. */
    pub fn count_points(&self, collection: &str, body: &Value) -> Result<(u64, f64)> {
        let started = Instant::now();
        let response = self.request(
            "POST",
            &format!("/collections/{collection}/points/count"),
            Some(body),
        )?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        let count = response
            .get("result")
            .and_then(|r| r.get("count"))
            .and_then(Value::as_u64)
            .ok_or_else(|| protocol(format!("Qdrant count returned no count: {response}")))?;
        Ok((count, elapsed_ms))
    }

    /** Create a geo payload index on `field_name` in `collection`. */
    pub fn create_geo_index(&self, collection: &str, field_name: &str) -> Result<()> {
        let body = json!({
            "field_name": field_name,
            "field_schema": "geo"
        });
        self.request(
            "PUT",
            &format!("/collections/{collection}/index?wait=true"),
            Some(&body),
        )?;
        Ok(())
    }

    /** Execute a grouped query (`/points/query/groups`) and return winning group head IDs + ms. */
    pub fn query_groups_ids(&self, collection: &str, body: &Value) -> Result<(Vec<u64>, f64)> {
        let started = Instant::now();
        let response = self.request(
            "POST",
            &format!("/collections/{collection}/points/query/groups"),
            Some(body),
        )?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        let groups = response
            .get("result")
            .and_then(|r| r.get("groups"))
            .and_then(Value::as_array)
            .ok_or_else(|| {
                protocol(format!(
                    "Qdrant query/groups returned no groups: {response}"
                ))
            })?;
        let mut out = Vec::with_capacity(groups.len());
        for g in groups {
            if let Some(id) = g
                .get("hits")
                .and_then(Value::as_array)
                .and_then(|h| h.first())
                .and_then(|p| p.get("id"))
                .and_then(Value::as_u64)
            {
                out.push(id);
            }
        }
        Ok((out, elapsed_ms))
    }

    /** Delete specific point IDs from `collection` synchronously. */
    pub fn delete_points(&self, collection: &str, ids: &[u64]) -> Result<f64> {
        let started = Instant::now();
        let body = json!({ "points": ids });
        self.request(
            "POST",
            &format!("/collections/{collection}/points/delete?wait=true"),
            Some(&body),
        )?;
        Ok(started.elapsed().as_secs_f64() * 1000.0)
    }

    /** Upsert a small batch of points synchronously (for live mixed read/write benchmarks). */
    pub fn upsert_points_sync(
        &self,
        collection: &str,
        ids: Vec<u64>,
        vectors: Vec<Vec<f32>>,
        payloads: Vec<Value>,
    ) -> Result<f64> {
        let started = Instant::now();
        let body = json!({
            "batch": {
                "ids": ids,
                "vectors": vectors,
                "payloads": payloads
            }
        });
        self.request(
            "PUT",
            &format!("/collections/{collection}/points?wait=true"),
            Some(&body),
        )?;
        Ok(started.elapsed().as_secs_f64() * 1000.0)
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
        let mut ids = Vec::new();
        let mut vectors = Vec::new();
        let mut payloads = Vec::new();
        let mut batch_size = UPSERT_BATCH_SIZE as u64;
        let mut start = 0u64;
        while start < rows {
            ids.clear();
            vectors.clear();
            payloads.clear();
            let first = build_point(start);
            if start == 0 && !first.1.is_empty() {
                // Keep JSON request body well below Qdrant's 32 MiB limit for 384d+/1536d vectors.
                batch_size = (500_000 / first.1.len() as u64).clamp(128, UPSERT_BATCH_SIZE as u64);
            }
            let end = (start + batch_size).min(rows);
            ids.push(first.0);
            vectors.push(first.1);
            payloads.push(first.2);
            for row in (start + 1)..end {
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
            if rows >= 50_000 && (end == rows || end / 25_000 > start / 25_000) {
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

    /** Trigger Qdrant segment vacuum/compaction after heavy deletions so `wait_collection_green` completes. */
    pub fn trigger_vacuum(&self, collection: &str) -> Result<f64> {
        let started = Instant::now();
        let body = json!({
            "optimizers_config": {
                "deleted_threshold": 0.05,
                "vacuum_min_vector_number": 100
            }
        });
        self.request("PATCH", &format!("/collections/{collection}"), Some(&body))?;
        Ok(started.elapsed().as_secs_f64() * 1000.0)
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

    /** Retrieve points by explicit IDs via `POST /collections/{collection}/points` with payload. */
    pub fn retrieve_points(&self, collection: &str, ids: &[u64]) -> Result<(Vec<u64>, f64)> {
        let body = json!({
            "ids": ids,
            "with_payload": true,
            "with_vector": false
        });
        let payload = serde_json::to_vec(&body)
            .map_err(|error| protocol(format!("Cannot encode Qdrant retrieve body: {error}")))?;
        let url = format!("{}/collections/{collection}/points", self.base_url);
        let started = Instant::now();
        let mut response = self
            .agent
            .post(&url)
            .header("Content-Type", "application/json")
            .send(&payload)
            .map_err(|error| io(format!("Qdrant retrieve failed: {error}")))?;
        let status = response.status();
        let mut bytes = Vec::new();
        response
            .body_mut()
            .as_reader()
            .read_to_end(&mut bytes)
            .map_err(|error| io(format!("Cannot read Qdrant retrieve response: {error}")))?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
        if !status.is_success() {
            return Err(protocol(format!(
                "Qdrant retrieve returned HTTP {status}: {}",
                String::from_utf8_lossy(&bytes).trim()
            )));
        }
        let parsed: Value = serde_json::from_slice(&bytes)
            .map_err(|error| protocol(format!("Qdrant retrieve returned invalid JSON: {error}")))?;
        let points = parsed
            .get("result")
            .and_then(Value::as_array)
            .ok_or_else(|| protocol("Qdrant retrieve response missing result array"))?;
        let mut got = Vec::with_capacity(points.len());
        for point in points {
            let id = point
                .get("id")
                .and_then(Value::as_u64)
                .ok_or_else(|| protocol("Qdrant retrieve point missing numeric id"))?;
            got.push(id);
        }
        Ok((got, elapsed_ms))
    }

    /** Run an exact filtered facet count via `POST /collections/{collection}/facet`. */
    pub fn facet_counts(
        &self,
        collection: &str,
        body: &Value,
    ) -> Result<(Vec<(String, u64)>, f64)> {
        let payload = serde_json::to_vec(body)
            .map_err(|error| protocol(format!("Cannot encode Qdrant facet body: {error}")))?;
        let url = format!("{}/collections/{collection}/facet", self.base_url);
        let started = Instant::now();
        let mut response = self
            .agent
            .post(&url)
            .header("Content-Type", "application/json")
            .send(&payload)
            .map_err(|error| io(format!("Qdrant facet failed: {error}")))?;
        let status = response.status();
        let mut bytes = Vec::new();
        response
            .body_mut()
            .as_reader()
            .read_to_end(&mut bytes)
            .map_err(|error| io(format!("Cannot read Qdrant facet response: {error}")))?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1_000.0;
        if !status.is_success() {
            return Err(protocol(format!(
                "Qdrant facet returned HTTP {status}: {}",
                String::from_utf8_lossy(&bytes).trim()
            )));
        }
        let parsed: Value = serde_json::from_slice(&bytes)
            .map_err(|error| protocol(format!("Qdrant facet returned invalid JSON: {error}")))?;
        let hits = parsed
            .get("result")
            .and_then(|r| r.get("hits"))
            .and_then(Value::as_array)
            .ok_or_else(|| protocol("Qdrant facet response missing result.hits"))?;
        let mut out = Vec::with_capacity(hits.len());
        for hit in hits {
            let val = hit
                .get("value")
                .and_then(|v| {
                    v.as_str()
                        .map(str::to_owned)
                        .or_else(|| v.as_u64().map(|n| n.to_string()))
                        .or_else(|| v.as_i64().map(|n| n.to_string()))
                })
                .ok_or_else(|| protocol("Qdrant facet hit missing value"))?;
            let cnt = hit
                .get("count")
                .and_then(Value::as_u64)
                .ok_or_else(|| protocol("Qdrant facet hit missing count"))?;
            out.push((val, cnt));
        }
        Ok((out, elapsed_ms))
    }

    /** Standalone thread-safe `/points/query` helper for multi-client concurrent benchmarks. */
    pub fn query_ids_on_port(port: u16, collection: &str, body: &Value) -> Result<(Vec<u64>, f64)> {
        let agent = ureq::Agent::new_with_defaults();
        let payload = serde_json::to_vec(body)
            .map_err(|error| protocol(format!("Cannot encode Qdrant query body: {error}")))?;
        let url = format!("http://127.0.0.1:{port}/collections/{collection}/points/query");
        let started = Instant::now();
        let mut response = agent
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

    /** Standalone thread-safe `PUT /points?wait=true` helper for concurrent writer threads. */
    pub fn put_points_on_port(port: u16, collection: &str, body: &Value) -> Result<()> {
        let agent = ureq::Agent::new_with_defaults();
        let payload = serde_json::to_vec(body)
            .map_err(|error| protocol(format!("Cannot encode Qdrant PUT points body: {error}")))?;
        let url = format!("http://127.0.0.1:{port}/collections/{collection}/points?wait=true");
        let mut response = agent
            .put(&url)
            .header("Content-Type", "application/json")
            .send(&payload)
            .map_err(|error| io(format!("Qdrant PUT points failed: {error}")))?;
        let status = response.status();
        let mut bytes = Vec::new();
        response
            .body_mut()
            .as_reader()
            .read_to_end(&mut bytes)
            .map_err(|error| io(format!("Cannot read Qdrant PUT response: {error}")))?;
        if !status.is_success() {
            return Err(protocol(format!(
                "Qdrant PUT points returned HTTP {status}: {}",
                String::from_utf8_lossy(&bytes).trim()
            )));
        }
        Ok(())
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
            "PATCH" => {
                let bytes = match body {
                    Some(value) => serde_json::to_vec(value).map_err(|error| {
                        protocol(format!("Cannot encode Qdrant PATCH JSON: {error}"))
                    })?,
                    None => Vec::new(),
                };
                self.agent
                    .patch(&url)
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
