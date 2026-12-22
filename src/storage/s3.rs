//! One runtime per chain and one pooled HTTP client per bucket. Inventory
//! captures opaque, quoted ETags. Every data GET is conditional, including
//! the first read and reads spanning a whole object.
use super::{root_path, Storage};
use anyhow::{ensure, Context, Result};
use futures_util::TryStreamExt;
use object_store::{
    aws::{AmazonS3, AmazonS3Builder},
    path::Path as Key,
    ClientOptions, GetOptions, ObjectStore, RetryConfig,
};
use std::{
    collections::BTreeMap,
    env, io,
    net::Ipv6Addr,
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    runtime::{Builder, Runtime},
    sync::Semaphore,
};
mod metrics;
pub(crate) const CONNECTIONS: usize = 8;
#[derive(Clone, Copy)]
pub(crate) enum Category {
    Metadata,
    Data,
    Wal,
}

fn valid_label(s: &str) -> bool {
    (1..=63).contains(&s.len())
        && !s.starts_with('-')
        && !s.ends_with('-')
        && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

fn valid_origin(origin: &str) -> bool {
    let Some((scheme, authority)) = origin.split_once("://") else {
        return false;
    };
    let host = match authority.rsplit_once(':') {
        Some((host, port)) if !authority.ends_with(']') => {
            if !port.bytes().all(|b| b.is_ascii_digit()) || !matches!(port.parse::<u16>(), Ok(1..))
            {
                return false;
            }
            host
        }
        _ => authority,
    };
    match scheme {
        "http" => host == "127.0.0.1",
        "https" => {
            (host.len() <= 253 && host.split('.').all(valid_label))
                || host
                    .strip_prefix('[')
                    .and_then(|s| s.strip_suffix(']'))
                    .is_some_and(|s| s.parse::<Ipv6Addr>().is_ok())
        }
        _ => false,
    }
}

struct Pool {
    rt: Runtime,
    slots: Semaphore,
    attempts: Arc<metrics::Attempts>,
    retries: usize,
    categories: [AtomicU64; 3],
    elapsed_us: AtomicU64,
    errors: AtomicU64,
    requests: AtomicU64,
    bytes: AtomicU64,
}
impl Drop for Pool {
    fn drop(&mut self) {
        tracing::info!(
            requests = self.requests.load(Ordering::Relaxed),
            bytes = self.bytes.load(Ordering::Relaxed),
            "S3 range reads"
        );
    }
}
#[derive(Default)]
pub(crate) struct Clients {
    buckets: BTreeMap<String, Arc<Client>>,
    pool: Option<Arc<Pool>>,
    retries: usize,
}
impl std::fmt::Debug for Clients {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("S3 clients")
    }
}
impl Clients {
    pub fn with_one_retry() -> Self {
        Self {
            retries: 1,
            ..Default::default()
        }
    }
    pub fn stats(&self) -> serde_json::Value {
        let Some(p) = &self.pool else {
            return serde_json::Value::Null;
        };
        let get = p.attempts.get.load(Ordering::Relaxed);
        serde_json::json!({
            "list":p.attempts.list.load(Ordering::Relaxed), "head":p.attempts.head.load(Ordering::Relaxed),
            "get":get,"get_retries":get.saturating_sub(p.requests.load(Ordering::Relaxed)),
            "bytes":p.bytes.load(Ordering::Relaxed),"get_errors":p.errors.load(Ordering::Relaxed),
            "data_bytes":p.categories[Category::Data as usize].load(Ordering::Relaxed),
            "metadata_bytes":p.categories[Category::Metadata as usize].load(Ordering::Relaxed),
            "wal_bytes":p.categories[Category::Wal as usize].load(Ordering::Relaxed),
            "get_us":p.elapsed_us.load(Ordering::Relaxed),"active":CONNECTIONS-p.slots.available_permits()
        })
    }
    pub fn reset(&self) {
        if let Some(p) = &self.pool {
            for field in [
                &p.requests,
                &p.attempts.list,
                &p.attempts.get,
                &p.attempts.head,
                &p.bytes,
                &p.errors,
                &p.elapsed_us,
            ]
            .into_iter()
            .chain(&p.categories)
            {
                field.store(0, Ordering::Relaxed);
            }
        }
    }
    pub(crate) fn inventory(&mut self, root: &Path) -> Result<Inventory> {
        self.inventory_matching(root, |_| true)
    }

    pub(crate) fn inventory_matching(
        &mut self,
        root: &Path,
        include: impl Fn(&str) -> bool,
    ) -> Result<Inventory> {
        let (bucket, prefix) = root_path(root)?
            .split_once('/')
            .context("missing S3 prefix")?;
        if self.pool.is_none() {
            self.pool = Some(Arc::new(Pool {
                rt: Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()?,
                slots: Semaphore::new(CONNECTIONS),
                attempts: Default::default(),
                retries: self.retries,
                categories: Default::default(),
                elapsed_us: AtomicU64::new(0),
                errors: AtomicU64::new(0),
                requests: AtomicU64::new(0),
                bytes: AtomicU64::new(0),
            }));
        }
        if !self.buckets.contains_key(bucket) {
            let client = Client::configured(bucket, self.pool.as_ref().unwrap().clone(), |key| {
                env::var(key)
            })?;
            self.buckets.insert(bucket.to_owned(), Arc::new(client));
        }
        self.buckets[bucket].inventory(prefix, include)
    }
}
struct Client {
    pool: Arc<Pool>,
    store: AmazonS3,
    endpoint: String,
}
pub(crate) struct Inventory {
    pub endpoint: String,
    pub objects: BTreeMap<String, Object>,
}
pub(crate) struct Object {
    client: Arc<Client>,
    key: Key,
    len: u64,
    etag: String,
    pub(crate) category: Category,
}
impl std::fmt::Debug for Object {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Object").field(&self.key).finish()
    }
}
impl Client {
    fn configured(
        bucket: &str,
        pool: Arc<Pool>,
        get: impl Fn(&str) -> Result<String, env::VarError>,
    ) -> Result<Self> {
        let region = get("AWS_REGION").context("missing AWS_REGION")?;
        ensure!(valid_label(&region), "invalid AWS_REGION");
        let endpoint = match get("AWS_ENDPOINT_URL_S3") {
            Ok(origin) => origin,
            Err(env::VarError::NotPresent) => format!("https://s3.{region}.amazonaws.com"),
            Err(_) => anyhow::bail!("invalid AWS_ENDPOINT_URL_S3"),
        };
        ensure!(
            valid_origin(&endpoint),
            "expected HTTPS origin in AWS_ENDPOINT_URL_S3 (HTTP only on 127.0.0.1)"
        );
        let credential = |key: &str| -> Result<String> {
            let value = get(key).with_context(|| format!("missing {key}"))?;
            ensure!(
                !value.is_empty() && value.bytes().all(|b| b.is_ascii_graphic()),
                "invalid {key}"
            );
            Ok(value)
        };
        let opts = ClientOptions::new()
            .with_allow_http(endpoint.starts_with("http://"))
            .with_http1_only()
            .with_pool_idle_timeout(Duration::from_secs(90))
            .with_pool_max_idle_per_host(CONNECTIONS)
            .with_timeout(Duration::from_secs(30));
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(bucket)
            .with_region(region)
            .with_endpoint(&endpoint)
            .with_virtual_hosted_style_request(false)
            .with_access_key_id(credential("AWS_ACCESS_KEY_ID")?)
            .with_secret_access_key(credential("AWS_SECRET_ACCESS_KEY")?)
            .with_client_options(opts)
            .with_http_connector(metrics::Meter(pool.attempts.clone()))
            .with_retry(RetryConfig {
                max_retries: pool.retries,
                ..Default::default()
            });
        if !matches!(get("AWS_SESSION_TOKEN"), Err(env::VarError::NotPresent)) {
            builder = builder.with_token(credential("AWS_SESSION_TOKEN")?);
        }
        Ok(Self {
            pool,
            store: builder.build()?,
            endpoint,
        })
    }
    fn inventory(
        self: &Arc<Self>,
        prefix: &str,
        include: impl Fn(&str) -> bool,
    ) -> Result<Inventory> {
        let prefix = Key::parse(prefix)?;
        self.pool.rt.block_on(async {
            let mut list = self.store.list(Some(&prefix));
            let mut objects = BTreeMap::new();
            let base = format!("{prefix}/");
            while let Some(meta) = list.try_next().await? {
                let key = meta
                    .location
                    .as_ref()
                    .strip_prefix(&base)
                    .context("unexpected S3 prefix")?;
                if !include(key) {
                    continue;
                }
                let key = key.to_owned();
                let etag = meta.e_tag.context("S3 LIST missing ETag")?;
                ensure!(
                    etag.len() > 2
                        && etag.starts_with('"')
                        && etag.ends_with('"')
                        && etag[1..etag.len() - 1]
                            .bytes()
                            .all(|b| b.is_ascii_graphic() && b != b'"'),
                    "invalid S3 ETag"
                );
                let object = Object {
                    client: self.clone(),
                    key: meta.location,
                    category: Category::Metadata,
                    len: meta.size,
                    etag,
                };
                ensure!(objects.insert(key, object).is_none(), "duplicate S3 object");
            }
            Ok(Inventory {
                endpoint: self.endpoint.clone(),
                objects,
            })
        })
    }
}
impl Object {
    pub(crate) fn etag(&self) -> &str {
        &self.etag
    }
    pub(crate) fn range(&self, start: u64, len: usize) -> Result<Vec<u8>> {
        let end = start
            .checked_add(len as u64)
            .context("S3 offset overflow")?;
        ensure!(len > 0 && end <= self.len, "invalid S3 range");
        let pool = &self.client.pool;
        let start_time = std::time::Instant::now();
        let result = pool.rt.block_on(async {
            let _slot = pool.slots.acquire().await?;
            let opts = GetOptions::new()
                .with_range(Some(start..end))
                .with_if_match(Some(self.etag.clone()));
            pool.requests.fetch_add(1, Ordering::Relaxed);
            let response = self.client.store.get_opts(&self.key, opts).await?;
            ensure!(
                response.meta.e_tag.as_ref() == Some(&self.etag),
                "unexpected S3 ETag"
            );
            ensure!(
                response.range == (start..end) && response.meta.size == self.len,
                "wrong S3 range or object size"
            );
            let mut bytes = Vec::with_capacity(len);
            let mut stream = response.into_stream();
            while let Some(chunk) = stream.try_next().await? {
                pool.bytes.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                pool.categories[self.category as usize]
                    .fetch_add(chunk.len() as u64, Ordering::Relaxed);
                ensure!(chunk.len() <= len - bytes.len(), "excess S3 response bytes");
                bytes.extend_from_slice(&chunk);
            }
            ensure!(
                bytes.len() == len,
                "short S3 response: {} vs {len}",
                bytes.len()
            );
            Ok(bytes)
        });
        pool.elapsed_us
            .fetch_add(start_time.elapsed().as_micros() as u64, Ordering::Relaxed);
        if result.is_err() {
            pool.errors.fetch_add(1, Ordering::Relaxed);
        }
        result
    }
}
impl Storage for Object {
    fn size(&self) -> io::Result<u64> {
        Ok(self.len)
    }
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        let len = (buf.len() as u64).min(self.len.saturating_sub(offset)) as usize;
        if len != 0 {
            buf[..len].copy_from_slice(&self.range(offset, len).map_err(io::Error::other)?);
        }
        Ok(len)
    }
}
#[cfg(test)]
#[path = "../../tests/unit/s3_storage_tests.rs"]
mod tests;
