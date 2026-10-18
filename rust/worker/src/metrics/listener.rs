use super::WorkerMetrics;
use http_body_util::Full;
use hyper::{
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
    Method, Request, Response, StatusCode,
};
use hyper_util::rt::TokioIo;
use std::{convert::Infallible, io, net::SocketAddr, time::Duration};
use tokio::net::TcpListener;

pub struct MetricsListener(TcpListener);

impl MetricsListener {
    pub async fn bind(address: SocketAddr) -> io::Result<Self> {
        // INVARIANT: unauthenticated process-wide metrics stay on literal loopback.
        // Operators must not expose this plaintext listener through public proxies.
        if !address.ip().is_loopback() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "metrics requires loopback",
            ));
        }
        Ok(Self(TcpListener::bind(address).await?))
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }

    pub async fn serve(self, metrics: WorkerMetrics) -> io::Result<()> {
        loop {
            let (stream, _) = self.0.accept().await?;
            let metrics = metrics.clone();
            // One active connection, bounded headers, and a whole-connection deadline
            // prevent monitoring from spawning unbounded tasks or delaying lease work.
            // Source: https://hyper.rs/guides/1/server/hello-world/
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                http1::Builder::new()
                    .keep_alive(false)
                    .max_headers(32)
                    .max_buf_size(8192)
                    .header_read_timeout(None)
                    .serve_connection(
                        TokioIo::new(stream),
                        service_fn(move |request| {
                            let metrics = metrics.clone();
                            async move { Ok::<_, Infallible>(response(request, &metrics).await) }
                        }),
                    ),
            )
            .await;
        }
    }
}

async fn response(request: Request<Incoming>, metrics: &WorkerMetrics) -> Response<Full<Bytes>> {
    let (status, body) = if request.uri().path() != "/metrics" {
        (StatusCode::NOT_FOUND, String::new())
    } else if request.method() != Method::GET {
        (StatusCode::METHOD_NOT_ALLOWED, String::new())
    } else if request.headers().contains_key("transfer-encoding")
        || request
            .headers()
            .get("content-length")
            .is_some_and(|n| n != "0")
    {
        (StatusCode::BAD_REQUEST, String::new())
    } else {
        // Failed host reads invalidate the whole scrape; partial or cached samples
        // would conceal monitoring failure. Never echo source paths or OS errors.
        match metrics.scrape().await {
            Ok(body) => (StatusCode::OK, body),
            Err(()) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "worker metrics unavailable\n".into(),
            ),
        }
    };
    let mut response = Response::builder()
        .status(status)
        .header("content-type", "text/plain; version=0.0.4; charset=utf-8")
        .header("cache-control", "no-store")
        .header("x-content-type-options", "nosniff")
        .header("connection", "close")
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    if status == StatusCode::METHOD_NOT_ALLOWED {
        response
            .headers_mut()
            .insert("allow", hyper::header::HeaderValue::from_static("GET"));
    }
    response
}
