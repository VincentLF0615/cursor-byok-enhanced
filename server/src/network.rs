//! Owns reusable outbound HTTP clients configured from persisted proxy settings.

use std::{sync::Arc, time::Duration};

use tokio::sync::RwLock;

use crate::{
    store::{ProxySettingsSecret, Store},
    Error, Result,
};

const LOCAL_NO_PROXY: &str = "localhost,127.0.0.0/8,::1";
/// Bound the connection phase for every outbound client so a blackholed
/// upstream fails promptly; streaming responses keep no total timeout so long
/// model turns still work (issue #52).
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct NetworkClients {
    store: Store,
    cache: Arc<RwLock<ClientCache>>,
}

#[derive(Default)]
struct ClientCache {
    default: Option<reqwest::Client>,
    cursor: Option<reqwest::Client>,
    provider: Option<(Duration, reqwest::Client)>,
}

impl NetworkClients {
    pub fn new(store: Store) -> Self {
        Self {
            store,
            cache: Arc::new(RwLock::new(ClientCache::default())),
        }
    }

    pub async fn default_client(&self) -> Result<reqwest::Client> {
        if let Some(client) = self.cache.read().await.default.clone() {
            return Ok(client);
        }
        let mut cache = self.cache.write().await;
        if let Some(client) = cache.default.clone() {
            return Ok(client);
        }
        let client = client_builder(&self.store).await?.build()?;
        cache.default = Some(client.clone());
        Ok(client)
    }

    pub async fn cursor_client(&self) -> Result<reqwest::Client> {
        if let Some(client) = self.cache.read().await.cursor.clone() {
            return Ok(client);
        }
        let mut cache = self.cache.write().await;
        if let Some(client) = cache.cursor.clone() {
            return Ok(client);
        }
        let client = client_builder(&self.store)
            .await?
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        cache.cursor = Some(client.clone());
        Ok(client)
    }

    pub async fn provider_client(&self, timeout: Duration) -> Result<reqwest::Client> {
        if let Some((_, client)) = self
            .cache
            .read()
            .await
            .provider
            .as_ref()
            .filter(|(cached_timeout, _)| *cached_timeout == timeout)
        {
            return Ok(client.clone());
        }
        let mut cache = self.cache.write().await;
        if let Some((_, client)) = cache
            .provider
            .as_ref()
            .filter(|(cached_timeout, _)| *cached_timeout == timeout)
        {
            return Ok(client.clone());
        }
        let client = client_builder(&self.store)
            .await?
            .timeout(timeout)
            .build()?;
        cache.provider = Some((timeout, client.clone()));
        Ok(client)
    }

    pub async fn invalidate(&self) {
        *self.cache.write().await = ClientCache::default();
    }
}

pub async fn client_builder(store: &Store) -> Result<reqwest::ClientBuilder> {
    let settings = store.proxy_settings_secret().await?;
    // Use the platform TLS stack for compatibility with provider gateways that
    // only offer legacy TLS 1.2 cipher suites unsupported by rustls.
    let mut builder = reqwest::Client::builder()
        .use_native_tls()
        .connect_timeout(CONNECT_TIMEOUT);
    if settings.mode.is_custom() {
        builder = builder.proxy(custom_proxy(&settings)?);
    }
    Ok(builder)
}

pub async fn client(store: &Store) -> Result<reqwest::Client> {
    Ok(client_builder(store).await?.build()?)
}

pub async fn blocking_client_builder(store: &Store) -> Result<reqwest::blocking::ClientBuilder> {
    let settings = store.proxy_settings_secret().await?;
    let mut builder = reqwest::blocking::Client::builder()
        .use_native_tls()
        .connect_timeout(CONNECT_TIMEOUT);
    if settings.mode.is_custom() {
        builder = builder.proxy(custom_proxy(&settings)?);
    }
    Ok(builder)
}

fn custom_proxy(settings: &ProxySettingsSecret) -> Result<reqwest::Proxy> {
    let mut proxy = reqwest::Proxy::all(&settings.address)?
        .no_proxy(reqwest::NoProxy::from_string(LOCAL_NO_PROXY));
    if settings.auth_enabled {
        proxy = proxy.basic_auth(&settings.username, &settings.password);
    }
    Ok(proxy)
}

pub fn reject_self_proxy(address: &str, local_proxy_port: u16) -> Result<()> {
    if local_proxy_port == 0 {
        return Ok(());
    }
    let url = url::Url::parse(address)
        .map_err(|error| Error::Config(format!("invalid proxy address: {error}")))?;
    if url.port_or_known_default() == Some(local_proxy_port) && url_host_is_loopback(&url) {
        return Err(Error::Config(
            "proxy address cannot point to the Cursor BYOK local proxy".into(),
        ));
    }
    Ok(())
}

fn url_host_is_loopback(url: &url::Url) -> bool {
    match url.host() {
        Some(url::Host::Domain(host)) => {
            host.trim_end_matches('.').eq_ignore_ascii_case("localhost")
        }
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::store::ProxyMode;

    fn custom_settings(address: String) -> ProxySettingsSecret {
        ProxySettingsSecret {
            mode: ProxyMode::Custom,
            address,
            auth_enabled: false,
            username: String::new(),
            password: String::new(),
        }
    }

    #[test]
    fn rejects_only_own_loopback_proxy_port() {
        for address in [
            "http://localhost:15721",
            "http://localhost.:15721",
            "http://127.0.0.2:15721",
            "http://[::1]:15721",
        ] {
            assert!(reject_self_proxy(address, 15721).is_err(), "{address}");
        }
        assert!(reject_self_proxy("http://127.0.0.1:7890", 15721).is_ok());
        assert!(reject_self_proxy("http://192.168.1.2:15721", 15721).is_ok());
        assert!(reject_self_proxy("http://127.0.0.1:15721", 0).is_ok());
    }

    #[tokio::test]
    async fn custom_proxy_bypasses_loopback_destinations() {
        let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy_address = proxy_listener.local_addr().unwrap();
        let target_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_address = target_listener.local_addr().unwrap();
        let target = tokio::spawn(async move {
            let (mut socket, _) = target_listener.accept().await.unwrap();
            let mut request = [0_u8; 1024];
            let _ = socket.read(&mut request).await.unwrap();
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await
                .unwrap();
        });
        let settings = custom_settings(format!("http://{proxy_address}"));
        let client = reqwest::Client::builder()
            .proxy(custom_proxy(&settings).unwrap())
            .build()
            .unwrap();

        let body = client
            .get(format!("http://{target_address}"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert_eq!(body, "ok");
        target.await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(50), proxy_listener.accept())
                .await
                .is_err(),
            "loopback destination unexpectedly reached the configured proxy"
        );
    }

    /// Returns the ALPN protocol list advertised in a TLS ClientHello, or
    /// `None` while the buffer does not yet hold a complete ClientHello.
    fn client_hello_alpn(data: &[u8]) -> Option<Vec<String>> {
        if data.len() < 5 || data[0] != 0x16 {
            return None;
        }
        let record_len = u16::from_be_bytes([data[3], data[4]]) as usize;
        let record = data.get(5..5 + record_len)?;
        if record.len() < 4 || record[0] != 0x01 {
            return None;
        }
        let handshake_len =
            ((record[1] as usize) << 16) | ((record[2] as usize) << 8) | record[3] as usize;
        let body = record.get(4..4 + handshake_len)?;
        let mut offset = 2 + 32;
        let session_len = *body.get(offset)? as usize;
        offset += 1 + session_len;
        let suites_len = u16::from_be_bytes([*body.get(offset)?, *body.get(offset + 1)?]) as usize;
        offset += 2 + suites_len;
        let methods_len = *body.get(offset)? as usize;
        offset += 1 + methods_len;
        let extensions_len =
            u16::from_be_bytes([*body.get(offset)?, *body.get(offset + 1)?]) as usize;
        offset += 2;
        let extensions = body.get(offset..offset + extensions_len)?;
        let mut cursor = 0;
        while cursor + 4 <= extensions.len() {
            let kind = u16::from_be_bytes([extensions[cursor], extensions[cursor + 1]]);
            let len = u16::from_be_bytes([extensions[cursor + 2], extensions[cursor + 3]]) as usize;
            let value = extensions.get(cursor + 4..cursor + 4 + len)?;
            if kind == 0x0010 {
                let mut protocols = Vec::new();
                let mut position = 2;
                while position < value.len() {
                    let name_len = value[position] as usize;
                    position += 1;
                    let name = value.get(position..position + name_len)?;
                    protocols.push(String::from_utf8_lossy(name).into_owned());
                    position += name_len;
                }
                return Some(protocols);
            }
            cursor += 4 + len;
        }
        Some(Vec::new())
    }

    #[tokio::test]
    async fn native_tls_clients_advertise_h2_over_alpn() {
        // agentn.global.api5.cursor.sh only speaks HTTP/2; reqwest's
        // native-tls backend sends ALPN and switches to h2 only when the
        // `native-tls-alpn` feature is enabled (issue #57).
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut hello = Vec::new();
            loop {
                let mut chunk = [0_u8; 1024];
                let read = tokio::time::timeout(Duration::from_secs(5), socket.read(&mut chunk))
                    .await
                    .expect("ClientHello in time")
                    .expect("read ClientHello");
                assert!(read > 0, "connection closed before ClientHello completed");
                hello.extend_from_slice(&chunk[..read]);
                if let Some(protocols) = client_hello_alpn(&hello) {
                    return protocols;
                }
            }
        });
        let store = crate::store::Store::connect_lite().await.unwrap();
        let client = client_builder(&store)
            .await
            .unwrap()
            .no_proxy()
            .build()
            .unwrap();
        let _ = tokio::time::timeout(
            Duration::from_secs(5),
            client.get(format!("https://{address}/")).send(),
        )
        .await;
        let protocols = server.await.unwrap();
        assert!(
            protocols.iter().any(|protocol| protocol == "h2"),
            "client did not advertise h2 ALPN: {protocols:?}"
        );
        assert!(
            protocols.iter().any(|protocol| protocol == "http/1.1"),
            "client did not advertise http/1.1 ALPN: {protocols:?}"
        );
    }
}
