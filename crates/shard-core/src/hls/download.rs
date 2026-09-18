//! Segment download pipeline: parallel fetch, ordered concatenation.

use crate::engine::error::{DownloadError, DownloadResult};
use crate::engine::http::EngineHttp;
use aes::cipher::{BlockDecryptMut, KeyIvInit, block_padding::Pkcs7};
use bytes::Bytes;
use futures_util::stream::{self, StreamExt};
use reqwest::Client;
use std::collections::BTreeMap;
use std::path::Path;
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc::Sender;

pub const DEFAULT_HLS_CONNECTIONS: usize = 4;

#[derive(Debug, Clone, Copy)]
pub struct HlsProgress {
    pub segments_total: usize,
    pub segments_done: usize,
    pub bytes_downloaded: u64,
}

#[derive(Debug, Clone)]
pub struct HlsOptions {
    /// Render a master playlist at this exact "WxH" resolution when present,
    /// otherwise the largest rendition is chosen.
    pub preferred_resolution: Option<(u64, u64)>,
    /// Parallel segment fetches in flight at once.
    pub connections: usize,
    /// Optional progress sink; each completed segment arrives as one message.
    pub progress_tx: Option<Sender<HlsProgress>>,
}

impl Default for HlsOptions {
    fn default() -> Self {
        Self {
            preferred_resolution: None,
            connections: DEFAULT_HLS_CONNECTIONS,
            progress_tx: None,
        }
    }
}

#[derive(Debug)]
pub struct HlsOutcome {
    pub dest_path: std::path::PathBuf,
    pub segments_downloaded: usize,
    pub total_bytes: u64,
}

/// Downloads every `#EXTINF`-listed segment of an HLS stream and concatenates
/// them in playlist order. Master playlists are unwound to their largest
/// rendition (or the `preferred_resolution` override) first. v1 performs no
/// resume and no DRM handling beyond the plaintext path.
pub async fn download_hls(
    address: &str,
    dest: &Path,
    options: HlsOptions,
) -> DownloadResult<HlsOutcome> {
    let client = EngineHttp::client()?;
    let (playlist_url, playlist) =
        resolve_media_playlist(&client, address, options.preferred_resolution).await?;
    if playlist.segments.is_empty() {
        return Err(DownloadError::InvalidArgument(
            "media playlist lists no segments".to_string(),
        ));
    }
    let capability = options.connections.max(1);
    let segment_meta = playlist
        .segments
        .iter()
        .map(|segment| {
            let url = super::resolve_segment_url(&playlist_url, &segment.uri)
                .map_err(|err| DownloadError::InvalidArgument(format!("segment url: {err}")))?;
            Ok::<(String, u64), DownloadError>((url, segment.sequence))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let key_material = resolve_key_material(&client, &playlist, &playlist_url).await?;
    match concat_segments(
        &client,
        &segment_meta,
        key_material.as_ref(),
        dest,
        capability,
        options.progress_tx,
    )
    .await
    {
        Ok(totals) => Ok(HlsOutcome {
            dest_path: dest.to_path_buf(),
            segments_downloaded: totals.segments,
            total_bytes: totals.bytes,
        }),
        Err(err) => {
            let _ = tokio::fs::remove_file(dest).await;
            Err(err)
        }
    }
}

/// Key/IV pair governing every segment under `EXT-X-KEY:METHOD=AES-128`.
#[derive(Clone)]
struct KeyMaterial {
    key: [u8; 16],
    /// IV from the playlist (same for all segments), else per-segment.
    fixed_iv: Option<[u8; 16]>,
}

async fn resolve_key_material(
    client: &Client,
    playlist: &super::Playlist,
    playlist_url: &str,
) -> DownloadResult<Option<KeyMaterial>> {
    let Some(key) = playlist.keys.last().filter(|key| key.method == "AES-128") else {
        return Ok(None);
    };
    let uri = key
        .uri
        .as_deref()
        .ok_or_else(|| DownloadError::InvalidArgument("AES-128 key without a URI".to_string()))?;
    let key_url = super::resolve_segment_url(playlist_url, uri)
        .map_err(|err| DownloadError::InvalidArgument(format!("key url: {err}")))?;
    let response = client.get(&key_url).send().await?.error_for_status()?;
    let bytes = response.bytes().await?;
    let key_bytes = bytes.as_ref().try_into().map_err(|_| {
        DownloadError::InvalidArgument(format!("AES-128 key is not 16 bytes (got {})", bytes.len()))
    })?;
    let fixed_iv = match key.iv.as_deref().map(parse_hex_iv) {
        Some(Ok(iv)) => Some(iv),
        Some(Err(_)) => {
            return Err(DownloadError::InvalidArgument(
                "AES-128 IV is not a 16-byte hex string".to_string(),
            ));
        }
        None => None,
    };
    Ok(Some(KeyMaterial {
        key: key_bytes,
        fixed_iv,
    }))
}

fn parse_hex_iv(value: &str) -> Result<[u8; 16], ()> {
    let hex = value.strip_prefix("0x").unwrap_or(value);
    if hex.len() != 32 {
        return Err(());
    }
    let mut out = [0u8; 16];
    for (i, slot) in out.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).map_err(|_| ())?;
    }
    Ok(out)
}

/// Default IV per RFC 8216: the segment's media sequence as a 128-bit
/// big-endian integer.
fn sequence_iv(sequence: u64) -> [u8; 16] {
    let mut iv = [0u8; 16];
    iv[8..].copy_from_slice(&sequence.to_be_bytes());
    iv
}

fn decrypt_segment(mut body: Vec<u8>, key: &[u8; 16], iv: &[u8; 16]) -> DownloadResult<Vec<u8>> {
    type Aes128Cbc = cbc::Decryptor<aes::Aes128>;
    let decryptor = Aes128Cbc::new_from_slices(key, iv)
        .map_err(|_| DownloadError::InvalidArgument("invalid AES-128 key or IV".to_string()))?;
    decryptor
        .decrypt_padded_mut::<Pkcs7>(&mut body)
        .map(|plain| plain.to_vec())
        .map_err(|_| {
            DownloadError::InvalidArgument("segment failed AES-128 padding validation".to_string())
        })
}

struct ConcatTotals {
    segments: usize,
    bytes: u64,
}

async fn concat_segments(
    client: &Client,
    segments: &[(String, u64)],
    key_material: Option<&KeyMaterial>,
    dest: &Path,
    capability: usize,
    progress_tx: Option<Sender<HlsProgress>>,
) -> DownloadResult<ConcatTotals> {
    let mut file = tokio::fs::File::create(dest).await?;
    let mut buffered: BTreeMap<usize, Bytes> = BTreeMap::new();
    let mut next_to_write = 0usize;
    let mut segments_done = 0usize;
    let mut bytes = 0u64;

    let mut stream = stream::iter(segments.iter().enumerate().map(|(index, (url, sequence))| {
        let url = url.clone();
        let client = client.clone();
        let key_material = key_material.cloned();
        async move {
            let response = client.get(&url).send().await?.error_for_status()?;
            let fetched = response.bytes().await?;
            let ready = match key_material {
                Some(material) => {
                    let iv = material.fixed_iv.unwrap_or(sequence_iv(*sequence));
                    Bytes::from(decrypt_segment(fetched.to_vec(), &material.key, &iv)?)
                }
                None => fetched,
            };
            Ok::<_, DownloadError>((index, ready))
        }
    }))
    .buffer_unordered(capability);

    while let Some(segment) = stream.next().await {
        let (index, fetched) = segment?;
        segments_done += 1;
        bytes += fetched.len() as u64;
        buffered.insert(index, fetched);
        while let Some(ready) = buffered.remove(&next_to_write) {
            file.write_all(&ready).await?;
            next_to_write += 1;
        }
        if let Some(tx) = &progress_tx {
            let _ = tx
                .send(HlsProgress {
                    segments_total: segments.len(),
                    segments_done,
                    bytes_downloaded: bytes,
                })
                .await;
        }
    }
    for trailing in buffered.values() {
        file.write_all(trailing).await?;
    }
    file.flush().await?;
    Ok(ConcatTotals {
        segments: segments_done,
        bytes,
    })
}

async fn resolve_media_playlist(
    client: &Client,
    address: &str,
    preferred_resolution: Option<(u64, u64)>,
) -> DownloadResult<(String, super::Playlist)> {
    let master_source = fetch_playlist(client, address).await?;
    let master = parse_playlist(&master_source, "master")?;
    if master.kind == super::PlaylistKind::Media {
        return Ok((address.to_string(), master));
    }
    if master.variants.is_empty() {
        return Err(DownloadError::InvalidArgument(
            "master playlist lists no variants".to_string(),
        ));
    }
    let rendered = super::select_variant(&master.variants, preferred_resolution)
        .ok_or_else(|| DownloadError::InvalidArgument("cannot pick a variant".to_string()))?;
    let media_url = super::resolve_segment_url(address, &rendered.uri)
        .map_err(|err| DownloadError::InvalidArgument(format!("variant url: {err}")))?;
    let media_source = fetch_playlist(client, &media_url).await?;
    let media = parse_playlist(&media_source, "media")?;
    Ok((media_url, media))
}

async fn fetch_playlist(client: &Client, url: &str) -> DownloadResult<String> {
    let response = client.get(url).send().await?.error_for_status()?;
    Ok(response.text().await?)
}

fn parse_playlist(source: &str, label: &str) -> DownloadResult<super::Playlist> {
    super::parse(source).map_err(|err| {
        DownloadError::InvalidArgument(format!("cannot parse {label} playlist: {err}"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hls::test_server;

    #[tokio::test]
    async fn concatenates_media_segments_in_playlist_order() {
        let server = test_server::spawn(vec![
            ("/media.m3u8".to_string(), media_fixture().into_bytes()),
            ("/seg0.bin".to_string(), b"part one-".to_vec()),
            ("/seg1.bin".to_string(), b"part two-".to_vec()),
            ("/seg2.bin".to_string(), b"part three".to_vec()),
        ])
        .await;
        let dest = temp_dest("concat.bin");
        let outcome = download_hls(
            &format!("http://{}/media.m3u8", server.addr),
            &dest,
            HlsOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(outcome.segments_downloaded, 3);
        assert_eq!(outcome.total_bytes, 28);
        assert_eq!(
            std::fs::read(&dest).unwrap(),
            b"part one-part two-part three"
        );
    }

    #[tokio::test]
    async fn unwinds_a_master_playlist_to_the_largest_rendition() {
        let server = test_server::spawn(vec![
            ("/master.m3u8".to_string(), master_fixture().into_bytes()),
            (
                "/low.m3u8".to_string(),
                b"#EXTM3U\n#EXTINF:1,\nlow0.bin\n".to_vec(),
            ),
            (
                "/high.m3u8".to_string(),
                b"#EXTM3U\n#EXTINF:1,\nhigh0.bin\n".to_vec(),
            ),
            ("/low0.bin".to_string(), b"LOW".to_vec()),
            ("/high0.bin".to_string(), b"HIGH".to_vec()),
        ])
        .await;
        let dest = temp_dest("master.bin");
        let outcome = download_hls(
            &format!("http://{}/master.m3u8", server.addr),
            &dest,
            HlsOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(outcome.segments_downloaded, 1);
        assert_eq!(std::fs::read(&dest).unwrap(), b"HIGH");
    }

    #[tokio::test]
    async fn honours_a_resolution_override_on_the_master() {
        let server = test_server::spawn(vec![
            ("/master.m3u8".to_string(), master_fixture().into_bytes()),
            (
                "/low.m3u8".to_string(),
                b"#EXTM3U\n#EXTINF:1,\nlow0.bin\n".to_vec(),
            ),
            (
                "/high.m3u8".to_string(),
                b"#EXTM3U\n#EXTINF:1,\nhigh0.bin\n".to_vec(),
            ),
            ("/low0.bin".to_string(), b"LOW".to_vec()),
            ("/high0.bin".to_string(), b"HIGH".to_vec()),
        ])
        .await;
        let dest = temp_dest("override.bin");
        let options = HlsOptions {
            preferred_resolution: Some((854, 480)),
            ..HlsOptions::default()
        };
        download_hls(
            &format!("http://{}/master.m3u8", server.addr),
            &dest,
            options,
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"LOW");
    }

    #[tokio::test]
    async fn a_missing_segment_fails_the_download() {
        let server = test_server::spawn(vec![(
            "/broken.m3u8".to_string(),
            b"#EXTM3U\n#EXTINF:1,\nmissing.bin\n".to_vec(),
        )])
        .await;
        let dest = temp_dest("broken.bin");
        let result = download_hls(
            &format!("http://{}/broken.m3u8", server.addr),
            &dest,
            HlsOptions::default(),
        )
        .await;
        assert!(result.is_err());
        assert!(!dest.exists());
    }

    #[tokio::test]
    async fn reports_progress_for_every_completed_segment() {
        let server = test_server::spawn(vec![
            ("/prog.m3u8".to_string(), media_fixture().into_bytes()),
            ("/seg0.bin".to_string(), b"part one-".to_vec()),
            ("/seg1.bin".to_string(), b"part two-".to_vec()),
            ("/seg2.bin".to_string(), b"part three".to_vec()),
        ])
        .await;
        let dest = temp_dest("prog.bin");
        let (progress_tx, mut progress_rx) = tokio::sync::mpsc::channel(8);
        let options = HlsOptions {
            progress_tx: Some(progress_tx),
            ..HlsOptions::default()
        };
        download_hls(&format!("http://{}/prog.m3u8", server.addr), &dest, options)
            .await
            .unwrap();
        let mut seen = Vec::new();
        while let Ok(event) = progress_rx.try_recv() {
            seen.push(event);
        }
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[2].segments_done, 3);
        assert_eq!(seen[2].segments_total, 3);
        assert_eq!(seen[2].bytes_downloaded, 28);
        assert!(
            seen.windows(2)
                .all(|pair| pair[0].segments_done < pair[1].segments_done)
        );
    }

    #[tokio::test]
    async fn decrypts_segments_under_an_explicit_iv() {
        let key = *b"0123456789abcdef";
        let iv = *b"abcdefghijklmnop";
        let plain: [Vec<u8>; 3] = [b"alpha-".to_vec(), b"beta-".to_vec(), b"gamma".to_vec()];
        let playlist = concat!(
            "#EXTM3U\n#EXT-X-TARGETDURATION:3\n",
            "#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\",IV=0x6162636465666768696a6b6c6d6e6f70\n",
            "#EXTINF:3.0,\nenc0.bin\n#EXTINF:3.0,\nenc1.bin\n#EXTINF:3.0,\nenc2.bin\n#EXT-X-ENDLIST\n"
        );
        let mut routes = vec![
            ("/enc.m3u8".to_string(), playlist.as_bytes().to_vec()),
            ("/key.bin".to_string(), key.to_vec()),
        ];
        for (index, part) in plain.iter().enumerate() {
            routes.push((format!("/enc{index}.bin"), aes_cbc_encrypt(part, &key, iv)));
        }
        let server = test_server::spawn(routes).await;
        let dest = temp_dest("enc-explicit.bin");
        download_hls(
            &format!("http://{}/enc.m3u8", server.addr),
            &dest,
            HlsOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), plain.concat());
    }

    #[tokio::test]
    async fn defaults_the_iv_to_the_media_sequence() {
        let key = *b"fedcba9876543210";
        let mut playlist = String::from(
            "#EXTM3U\n#EXT-X-TARGETDURATION:3\n#EXT-X-MEDIA-SEQUENCE:5\n#EXT-X-KEY:METHOD=AES-128,URI=\"key.bin\"\n",
        );
        for index in 0..2 {
            playlist.push_str("#EXTINF:3.0,\n");
            playlist.push_str(&format!("s{index}.bin\n"));
        }
        playlist.push_str("#EXT-X-ENDLIST\n");
        let mut routes = vec![
            ("/seq.m3u8".to_string(), playlist.into_bytes()),
            ("/key.bin".to_string(), key.to_vec()),
        ];
        let parts: [&[u8]; 2] = [b"one-", b"two"];
        for (index, part) in parts.iter().enumerate() {
            let iv = super::sequence_iv(5 + index as u64);
            routes.push((format!("/s{index}.bin"), aes_cbc_encrypt(part, &key, iv)));
        }
        let server = test_server::spawn(routes).await;
        let dest = temp_dest("enc-seq.bin");
        download_hls(
            &format!("http://{}/seq.m3u8", server.addr),
            &dest,
            HlsOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), b"one-two");
    }

    #[tokio::test]
    async fn rejects_a_non_playlist_document() {
        let server = test_server::spawn(vec![(
            "/index.html".to_string(),
            b"<html>not a playlist</html>".to_vec(),
        )])
        .await;
        let dest = temp_dest("nope.bin");
        let result = download_hls(
            &format!("http://{}/index.html", server.addr),
            &dest,
            HlsOptions::default(),
        )
        .await;
        assert!(result.is_err());
    }

    fn media_fixture() -> String {
        "#EXTM3U\n#EXT-X-TARGETDURATION:4\n#EXTINF:4.0,\nseg0.bin\n#EXTINF:4.0,\nseg1.bin\n#EXTINF:4.0,\nseg2.bin\n#EXT-X-ENDLIST\n"
            .to_string()
    }

    fn master_fixture() -> String {
        "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=240000,RESOLUTION=854x480\nlow.m3u8\n#EXT-X-STREAM-INF:BANDWIDTH=2400000,RESOLUTION=1920x1080\nhigh.m3u8\n"
            .to_string()
    }

    fn aes_cbc_encrypt(plain: &[u8], key: &[u8; 16], iv: [u8; 16]) -> Vec<u8> {
        use aes::cipher::{BlockEncrypt, KeyInit};
        let padding = 16 - (plain.len() % 16);
        let mut padded = plain.to_vec();
        padded.extend(std::iter::repeat_n(padding as u8, padding));
        let cipher = aes::Aes128::new_from_slice(key).unwrap();
        let mut out = Vec::with_capacity(padded.len());
        let mut previous = iv;
        for chunk in padded.as_chunks::<16>().0 {
            let mut block = [0u8; 16];
            for (dest, (byte, prev)) in block.iter_mut().zip(chunk.iter().zip(previous.iter())) {
                *dest = byte ^ prev;
            }
            cipher.encrypt_block((&mut block).into());
            out.extend_from_slice(&block);
            previous = block;
        }
        out
    }

    fn temp_dest(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("shard-hls-{name}"))
    }
}
