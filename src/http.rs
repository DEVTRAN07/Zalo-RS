//! HTTP engine: cookie-aware `reqwest` wrapper with retry and timeout.

use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, ACCEPT_ENCODING, ACCEPT_LANGUAGE, CONTENT_TYPE, ORIGIN, REFERER, USER_AGENT};
use reqwest::Method;
use reqwest_cookie_store::CookieStoreMutex;
use std::sync::Arc;
use std::time::{Duration, Instant};
use url::Url;

use crate::context::{ContextBase, HttpState, RetryOptions};
use crate::errors::{Result, ZaloApiError, ZaloError};
use crate::{zlog_warn};

const ZALO_ORIGIN: &str = "https://chat.zalo.me";
#[allow(dead_code)]
const LOGIN_REFERER: &str = "https://id.zalo.me/";

const RETRYABLE_STATUS: &[u16] = &[408, 425, 429, 500, 502, 503, 504];

fn is_retryable_status(status: u16) -> bool {
    RETRYABLE_STATUS.contains(&status)
}

fn is_retryable_method(method: &Method, policy: &RetryOptions) -> bool {
    policy
        .methods
        .iter()
        .any(|m| m.eq_ignore_ascii_case(method.as_str()))
}

/// Builds a Zalo API URL, appending query params and (by default) the API
/// version/type markers.
pub fn make_url(
    ctx: &ContextBase,
    base_url: &str,
    params: &[(&str, String)],
    api_version: bool,
) -> Result<String> {
    let mut url = Url::parse(base_url)?;
    {
        let mut pairs = url.query_pairs_mut();
        for (k, v) in params {
            pairs.append_pair(k, v);
        }
        if api_version {
            // Only add if not present
            drop(pairs);
            let has_ver = url.query_pairs().any(|(k, _)| k == "zpw_ver");
            let has_type = url.query_pairs().any(|(k, _)| k == "zpw_type");
            let mut pairs = url.query_pairs_mut();
            if !has_ver {
                pairs.append_pair("zpw_ver", &ctx.api_version.to_string());
            }
            if !has_type {
                pairs.append_pair("zpw_type", &ctx.api_type.to_string());
            }
        }
    }
    Ok(url.to_string())
}

/// Build default browser-like headers.
pub fn default_headers(user_agent: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(ACCEPT, HeaderValue::from_static("application/json, text/plain, */*"));
    headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("gzip, deflate, br"));
    headers.insert(ACCEPT_LANGUAGE, HeaderValue::from_static("en-US,en;q=0.9"));
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/x-www-form-urlencoded"));
    headers.insert(ORIGIN, HeaderValue::from_static(ZALO_ORIGIN));
    headers.insert(REFERER, HeaderValue::from_static("https://chat.zalo.me/"));
    if let Ok(v) = HeaderValue::from_str(user_agent) {
        headers.insert(USER_AGENT, v);
    }
    headers
}

/// Initialize an HTTP client with the given cookie jar.
pub async fn init_http(ctx: &ContextBase, cookie_store: Arc<CookieStoreMutex>) -> Result<()> {
    let client = reqwest::Client::builder()
        .tcp_nodelay(true)
        .connect_timeout(Duration::from_secs(5))
        .tcp_keepalive(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(32)
        .cookie_provider(cookie_store.clone())
        .gzip(true)
        .brotli(true)
        .deflate(true)
        .build()?;
    let mut guard = ctx.http.lock().await;
    *guard = Some(HttpState { client, cookie_store });
    Ok(())
}

/// Get the HTTP client, or error if not initialized.
pub async fn get_http(ctx: &ContextBase) -> Result<HttpState> {
    let guard = ctx.http.lock().await;
    guard
        .clone()
        .ok_or_else(|| ZaloError::Api(ZaloApiError::new("HTTP client not initialized (no cookies/session)")))
}

fn retry_delay_ms(policy: &RetryOptions, attempt: u32, retry_after: Option<&str>) -> u64 {
    if let Some(ra) = retry_after {
        if let Ok(secs) = ra.trim().parse::<f64>() {
            if secs >= 0.0 {
                return ((secs * 1000.0) as u64).min(policy.max_delay_ms);
            }
        }
    }
    let exponential = (policy.delay_ms.saturating_mul(2u64.saturating_pow(attempt))).min(policy.max_delay_ms);
    let jitter = rand::random::<u64>() % (exponential / 2 + 1);
    exponential / 2 + jitter
}

/// Perform an HTTP request with retry, timeout, and cookie handling.
///
/// `raw=true` skips default header injection (cookies still handled by the jar).
pub async fn request(
    ctx: &ContextBase,
    method: Method,
    url: &str,
    body: Option<String>,
    extra_headers: Option<HeaderMap>,
    raw: bool,
) -> Result<reqwest::Response> {
    let policy = &ctx.options.retry;
    let retryable = is_retryable_method(&method, policy);
    let http = get_http(ctx).await?;
    let user_agent = ctx.user_agent.clone().unwrap_or_default();

    // Deadline TỔNG cho cả request (mọi attempt + backoff): chỉ bật khi
    // `policy.total_deadline_ms > 0` (mặc định 0 = tắt).
    let started = Instant::now();
    for attempt in 0..=policy.limit {
        if policy.total_deadline_ms > 0
            && started.elapsed() > Duration::from_millis(policy.total_deadline_ms)
        {
            let elapsed_ms = started.elapsed().as_millis();
            zlog_warn!(
                "Request to {} timed out after {}ms (total deadline {}ms)",
                url,
                elapsed_ms,
                policy.total_deadline_ms
            );
            return Err(ZaloError::Api(ZaloApiError::new(format!(
                "Request to {} timed out after {}ms (total deadline {}ms)",
                url, elapsed_ms, policy.total_deadline_ms
            ))));
        }
        let mut headers = if raw {
            HeaderMap::new()
        } else {
            default_headers(&user_agent)
        };
        if let Some(extra) = &extra_headers {
            for (k, v) in extra.iter() {
                headers.insert(k.clone(), v.clone());
            }
        }

        let mut req = http.client.request(method.clone(), url).headers(headers);
        if let Some(b) = &body {
            req = req.body(b.clone());
        }
        if policy.timeout_ms > 0 {
            req = req.timeout(Duration::from_millis(policy.timeout_ms));
        }

        match req.send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let exhausted = attempt >= policy.limit;
                if !retryable || exhausted || resp.status().is_success() || !is_retryable_status(status) {
                    return Ok(resp);
                }
                let retry_after = resp
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .map(|s| s.to_string());
                let wait = retry_delay_ms(policy, attempt, retry_after.as_deref());
                zlog_warn!(
                    "Request to {} failed with status {}, retrying in {}ms ({}/{})",
                    url,
                    status,
                    wait,
                    attempt + 1,
                    policy.limit
                );
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
            Err(e) => {
                // Connect error (refused / unreachable / DNS) fail NGAY sau
                // attempt 1, KHÔNG retry: endpoint đã chết thì retry 3 lần
                // với backoff chỉ đốt thời gian (baseline GET cổng đóng
                // với limit 3 mất ~18s). Các lỗi transport khác (timeout,
                // reset giữa chừng...) vẫn retry như cũ.
                if e.is_connect() {
                    zlog_warn!(
                        "Request to {} failed to connect ({}), not retrying (connect errors fail fast)",
                        url,
                        e
                    );
                    return Err(e.into());
                }
                let exhausted = attempt >= policy.limit;
                if !retryable || exhausted {
                    return Err(e.into());
                }
                let wait = retry_delay_ms(policy, attempt, None);
                zlog_warn!(
                    "Request to {} failed ({}), retrying in {}ms ({}/{})",
                    url,
                    e,
                    wait,
                    attempt + 1,
                    policy.limit
                );
                tokio::time::sleep(Duration::from_millis(wait)).await;
            }
        }
    }

    Err(ZaloError::Api(ZaloApiError::new("request: unreachable retry state")))
}

/// Convenience: POST with form-encoded body.
pub async fn post_form(ctx: &ContextBase, url: &str, form: &[(&str, String)]) -> Result<reqwest::Response> {
    let body = form
        .iter()
        .map(|(k, v)| format!("{}={}", urlencoding::encode(k), urlencoding::encode(v)))
        .collect::<Vec<_>>()
        .join("&");
    request(ctx, Method::POST, url, Some(body), None, false).await
}

/// Convenience: GET.
pub async fn get(ctx: &ContextBase, url: &str) -> Result<reqwest::Response> {
    request(ctx, Method::GET, url, None, None, false).await
}

/// Convenience: HEAD.
pub async fn head(ctx: &ContextBase, url: &str) -> Result<reqwest::Response> {
    request(ctx, Method::HEAD, url, None, None, false).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::context::create_context;

    async fn test_ctx(policy: RetryOptions) -> ContextBase {
        let mut ctx = create_context(30, 685);
        ctx.user_agent = Some("test-agent".into());
        ctx.options.retry = policy;
        let jar = Arc::new(CookieStoreMutex::new(cookie_store::CookieStore::default()));
        init_http(&ctx, jar).await.expect("init_http");
        ctx
    }

    /// Cổng localhost chắc chắn đóng: bind rồi thả ngay.
    fn closed_port() -> u16 {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        port
    }

    #[tokio::test]
    async fn request_connect_error_fails_fast_without_retry() {
        // GET tới cổng localhost đã đóng, limit 3: bản cũ retry 3 lần
        // (backoff 250+500+1000ms, ~18s với host không tới được); bản mới
        // fail ngay sau attempt 1, không sleep lần nào.
        let policy = RetryOptions {
            limit: 3,
            ..RetryOptions::default()
        };
        let ctx = test_ctx(policy).await;
        let url = format!("http://127.0.0.1:{}/", closed_port());
        let started = Instant::now();
        let res = request(&ctx, Method::GET, &url, None, None, false).await;
        assert!(res.is_err(), "GET to a closed port must fail");
        // Bản cũ tốn tối thiểu 1750ms backoff (250+500+1000); bản mới
        // không có sleep nào nên phải xong dưới 1.5s kể cả khi máy tải nặng.
        assert!(
            started.elapsed() < Duration::from_millis(1500),
            "connect error must fail fast, took {:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn request_total_deadline_stops_retries() {
        // Blackhole local: accept kết nối rồi im lặng, không trả gì.
        // timeout 200ms/attempt, limit 5, deadline tổng 300ms -> phải
        // dừng bằng lỗi deadline thay vì chạy hết 6 attempt.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                if let Ok(s) = stream {
                    // Giữ kết nối mở, không trả gì: request kẹt tới timeout.
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_secs(30));
                        drop(s);
                    });
                }
            }
        });
        let policy = RetryOptions {
            limit: 5,
            delay_ms: 50,
            max_delay_ms: 50,
            timeout_ms: 200,
            total_deadline_ms: 300,
            ..RetryOptions::default()
        };
        let ctx = test_ctx(policy).await;
        let url = format!("http://127.0.0.1:{}/", port);
        let started = Instant::now();
        let res = request(&ctx, Method::GET, &url, None, None, false).await;
        assert!(res.is_err(), "blackholed GET must fail");
        let msg = format!("{:?}", res.unwrap_err());
        assert!(
            msg.contains("total deadline"),
            "error must name the deadline: {msg}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "deadline must bound the request, took {:?}",
            started.elapsed()
        );
    }
}
