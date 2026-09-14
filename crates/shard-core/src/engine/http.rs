use crate::engine::error::DownloadResult;
use http::header::{AUTHORIZATION, COOKIE, HeaderMap, HeaderValue};
use reqwest::Client as HttpClient;
use reqwest::redirect::Policy as RedirectPolicy;

/// HTTP basic-auth credentials carried by a download.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BasicAuth {
    pub username: String,
    pub password: String,
}

/// One cookie pair sent with every request of a download.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cookie {
    pub name: String,
    pub value: String,
}

pub struct EngineHttp;

impl EngineHttp {
    pub fn client() -> DownloadResult<HttpClient> {
        Self::client_with(None, &[], None)
    }

    /// Build a client configured with the download's optional auth, cookie
    /// and proxy settings. `None`/empty mean "no customization"; the shared
    /// manager client is the common case and only downloads that carry extras
    /// pay for an individually crafted client.
    pub fn client_with(
        auth: Option<&BasicAuth>,
        cookies: &[Cookie],
        proxy: Option<&str>,
    ) -> DownloadResult<HttpClient> {
        let mut builder = HttpClient::builder().redirect(RedirectPolicy::limited(10));
        if let Some(auth) = auth {
            let mut headers = HeaderMap::new();
            headers.insert(
                AUTHORIZATION,
                basic_auth_header(&auth.username, &auth.password),
            );
            if let Some(cookies) = cookie_header(cookies) {
                headers.insert(COOKIE, HeaderValue::from_str(&cookies)?);
            }
            builder = builder.default_headers(headers);
        } else if let Some(cookies) = cookie_header(cookies) {
            let mut headers = HeaderMap::new();
            headers.insert(COOKIE, HeaderValue::from_str(&cookies)?);
            builder = builder.default_headers(headers);
        }
        if let Some(proxy_url) = proxy {
            builder = builder.proxy(reqwest::Proxy::all(proxy_url)?);
        }
        Ok(builder.build()?)
    }
}

/// Build a `Basic <base64(user:pass)>` authorization header value.
fn basic_auth_header(username: &str, password: &str) -> HeaderValue {
    let token = base64_encode(format!("{username}:{password}").as_bytes());
    HeaderValue::from_str(&format!("Basic {token}")).expect("base64 token is header-safe")
}

/// Base64 encoder for the basic auth scheme (no external dependency needed for
/// a format this small).
fn base64_encode(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = chunk.get(1).copied().unwrap_or(0) as u32;
        let b2 = chunk.get(2).copied().unwrap_or(0) as u32;
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(ALPHABET[(triple >> 18 & 0x3f) as usize] as char);
        out.push(ALPHABET[(triple >> 12 & 0x3f) as usize] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(triple >> 6 & 0x3f) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[(triple & 0x3f) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Serialize cookies into a single `Cookie` header value, or `None` when the
/// list is empty.
fn cookie_header(cookies: &[Cookie]) -> Option<String> {
    if cookies.is_empty() {
        return None;
    }
    let mut header = String::new();
    for (index, cookie) in cookies.iter().enumerate() {
        if index > 0 {
            header.push_str("; ");
        }
        header.push_str(&cookie.name);
        header.push('=');
        header.push_str(&cookie.value);
    }
    Some(header)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_cookie_list_has_no_header() {
        assert_eq!(cookie_header(&[]), None);
    }

    #[test]
    fn cookies_join_into_one_header_value() {
        let header = cookie_header(&[
            Cookie {
                name: "session".into(),
                value: "abc".into(),
            },
            Cookie {
                name: "theme".into(),
                value: "dark".into(),
            },
        ])
        .expect("cookies present");
        assert_eq!(header, "session=abc; theme=dark");
    }

    #[test]
    fn basic_auth_is_base64_user_password() {
        let header = basic_auth_header("user", "pass");
        // user:pass -> dXNlcjpwYXNz
        assert_eq!(header, "Basic dXNlcjpwYXNz");
    }

    #[test]
    fn base64_pads_short_input() {
        assert_eq!(base64_encode(b"a"), "YQ==");
        assert_eq!(base64_encode(b"ab"), "YWI=");
        assert_eq!(base64_encode(b"abc"), "YWJj");
    }

    #[tokio::test]
    async fn client_with_sends_auth_and_cookie_headers() {
        use crate::engine::test_server::TestServer;

        let server = TestServer::spawn(vec![b'x'; 64]).await;
        let client = EngineHttp::client_with(
            Some(&BasicAuth {
                username: "alice".into(),
                password: "pw".into(),
            }),
            &[Cookie {
                name: "session".into(),
                value: "abc123".into(),
            }],
            None,
        )
        .expect("client builds");
        let response = client.get(server.url()).send().await.expect("request ok");
        drop(response);

        // Basic auth round-trips as base64(user:pass); cookie as a single header.
        assert_eq!(
            server.last_request_header("authorization").as_deref(),
            Some("Basic YWxpY2U6cHc=")
        );
        assert_eq!(
            server.last_request_header("cookie").as_deref(),
            Some("session=abc123")
        );
    }

    #[test]
    fn client_builds_without_special_options() {
        let client = EngineHttp::client().expect("client builds");
        assert!(client.get("http://example.invalid").build().is_ok());
    }
}