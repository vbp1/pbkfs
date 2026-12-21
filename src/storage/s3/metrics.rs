//! Count actual HTTP attempts including paginated LISTs. Do not retain headers,
//! URLs, credentials, or a reference back to the runtime.
use futures_util::future::BoxFuture;
use object_store::{
    client::{
        HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
        ReqwestConnector,
    },
    ClientOptions,
};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
#[derive(Default, Debug)]
pub(super) struct Attempts {
    pub list: AtomicU64,
    pub head: AtomicU64,
    pub get: AtomicU64,
}
#[derive(Debug)]
pub(super) struct Meter(pub Arc<Attempts>);
impl HttpConnector for Meter {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let inner = ReqwestConnector::default().connect(options)?;
        Ok(HttpClient::new(Counted {
            inner,
            metrics: self.0.clone(),
        }))
    }
}
#[derive(Debug)]
struct Counted {
    inner: HttpClient,
    metrics: Arc<Attempts>,
}
impl HttpService for Counted {
    fn call<'a, 'b>(&'a self, req: HttpRequest) -> BoxFuture<'b, Result<HttpResponse, HttpError>>
    where
        'a: 'b,
        Self: 'b,
    {
        let counter = match req.method().as_str() {
            "HEAD" => &self.metrics.head,
            "GET" if req.headers().contains_key("range") => &self.metrics.get,
            // The only non-range GET in this read-only client is ListObjectsV2.
            "GET" => &self.metrics.list,
            _ => return Box::pin(self.inner.execute(req)),
        };
        counter.fetch_add(1, Ordering::Relaxed);
        Box::pin(self.inner.execute(req))
    }
}
