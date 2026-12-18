//! Public release metadata only: this module never downloads or installs packages.
use serde::{Deserialize, Serialize};
use std::{cmp::Ordering, io::Read, path::Path, time::Duration};

pub const VERSION: &str = env!("FNSYNC_RELEASE_VERSION");
pub const COMMIT: &str = env!("FNSYNC_BUILD_COMMIT");
pub const RELEASES_URL: &str = "https://github.com/rkevincn/FNSync-Linux-rust/releases";
const ENDPOINT: &str = "https://api.github.com/repos/rkevincn/FNSync-Linux-rust/releases/latest";
const DAY: u64 = 86_400;
const MAX_METADATA: usize = 512 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Version {
    core: [u64; 3],
    revision: Vec<u64>,
}

impl Version {
    pub fn parse(value: &str) -> Option<Self> {
        if value.len() > 100 {
            return None;
        }
        let value = value.strip_prefix('v').unwrap_or(value);
        let (core, revision) = value.split_once('-').unwrap_or((value, ""));
        let numbers = |text: &str| -> Option<Vec<u64>> {
            text.split('.')
                .map(|part| {
                    if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
                        return None;
                    }
                    part.parse().ok()
                })
                .collect()
        };
        let core: [u64; 3] = numbers(core)?.try_into().ok()?;
        let mut revision = if revision.is_empty() {
            if value.contains('-') {
                return None;
            }
            Vec::new()
        } else {
            if revision.split('.').next()?.len() != 8 {
                return None;
            }
            numbers(revision)?
        };
        while revision.last() == Some(&0) {
            revision.pop();
        }
        Some(Self { core, revision })
    }

    pub fn is_development(&self) -> bool {
        self.revision.is_empty()
    }

    fn compare(&self, other: &Self) -> Ordering {
        self.core
            .cmp(&other.core)
            .then_with(|| self.revision.cmp(&other.revision))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Asset {
    pub name: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Metadata {
    pub tag_name: String,
    pub html_url: String,
    pub body: Option<String>,
    pub draft: bool,
    pub prerelease: bool,
    pub assets: Vec<Asset>,
}

#[derive(Clone, Debug)]
pub struct Release {
    pub version: String,
    pub url: String,
    pub notes: String,
    pub compatible_asset: bool,
}

#[derive(Clone, Debug)]
pub enum CheckResult {
    Current,
    Available(Release),
    /// Same core version, but the source build has no published revision.
    Development(Release),
}

impl CheckResult {
    pub fn available(&self) -> Option<&Release> {
        match self {
            Self::Available(release) => Some(release),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Network,
    RateLimited,
    NoRelease,
    InvalidRelease,
    TooLarge,
    WorkerStopped,
}

impl Error {
    pub fn key(self) -> &'static str {
        match self {
            Self::Network => "update.checkFailed",
            Self::RateLimited => "update.rateLimited",
            Self::NoRelease => "update.noRelease",
            Self::InvalidRelease => "update.invalidRelease",
            Self::TooLarge => "update.metadataTooLarge",
            Self::WorkerStopped => "update.workerStopped",
        }
    }
}

pub fn evaluate(metadata: &Metadata, current: &str, arch: &str) -> Result<CheckResult, Error> {
    let mut latest = Version::parse(&metadata.tag_name).ok_or(Error::InvalidRelease)?;
    let current = Version::parse(current).ok_or(Error::InvalidRelease)?;
    // Construct and check the destination: remote metadata cannot open a
    // different repository or an arbitrary URL in the user's browser.
    let expected = format!("{RELEASES_URL}/tag/{}", metadata.tag_name);
    if metadata.draft || metadata.prerelease || metadata.html_url != expected {
        return Err(Error::InvalidRelease);
    }
    let mut version = metadata.tag_name.trim_start_matches('v').to_owned();
    // The release workflow also accepts plain vX.Y.Z tags while packaging
    // dated revisions. Resolve those from consistent package filenames.
    if latest.is_development() {
        let mut packaged: Option<(Version, String)> = None;
        for asset in &metadata.assets {
            let Some(value) = package_version(&asset.name) else {
                continue;
            };
            let Some(parsed) = Version::parse(value) else {
                continue;
            };
            if parsed.core != latest.core || parsed.is_development() {
                continue;
            }
            if packaged
                .as_ref()
                .is_some_and(|(previous, _)| previous.compare(&parsed) != Ordering::Equal)
            {
                return Err(Error::InvalidRelease);
            }
            packaged = Some((parsed, value.trim_start_matches('v').to_owned()));
        }
        if let Some((parsed, value)) = packaged {
            latest = parsed;
            version = value;
        }
    }
    let names = match arch {
        "x86_64" => vec![
            format!("fnsync_{version}_amd64.deb"),
            format!("fnsync-{version}-x86_64.AppImage"),
        ],
        "aarch64" => vec![
            format!("fnsync_{version}_arm64.deb"),
            format!("fnsync-{version}-aarch64.AppImage"),
        ],
        _ => Vec::new(),
    };
    let release = Release {
        version,
        url: expected,
        notes: metadata
            .body
            .as_deref()
            .unwrap_or_default()
            .chars()
            .take(12_000)
            .collect(),
        compatible_asset: metadata
            .assets
            .iter()
            .any(|asset| names.contains(&asset.name)),
    };
    if current.core == latest.core && current.is_development() {
        return Ok(CheckResult::Development(release));
    }
    Ok(if latest.compare(&current) == Ordering::Greater {
        CheckResult::Available(release)
    } else {
        CheckResult::Current
    })
}

fn package_version(name: &str) -> Option<&str> {
    for (prefix, suffix) in [
        ("fnsync_", "_amd64.deb"),
        ("fnsync_", "_arm64.deb"),
        ("fnsync-", "-x86_64.AppImage"),
        ("fnsync-", "-aarch64.AppImage"),
    ] {
        if let Some(version) = name
            .strip_prefix(prefix)
            .and_then(|s| s.strip_suffix(suffix))
        {
            return Some(version);
        }
    }
    None
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Cache {
    pub last_attempt: u64,
    pub etag: Option<String>,
    pub release: Option<Metadata>,
    pub last_notified: Option<String>,
}

impl Cache {
    pub fn load(path: &Path) -> Self {
        let read = || -> Option<Self> {
            let file = std::fs::File::open(path).ok()?;
            let mut bytes = Vec::new();
            file.take(MAX_METADATA as u64 + 1)
                .read_to_end(&mut bytes)
                .ok()?;
            if bytes.len() > MAX_METADATA {
                return None;
            }
            serde_json::from_slice(&bytes).ok()
        };
        read().unwrap_or_default()
    }

    pub fn save(&self, path: &Path) -> Result<(), String> {
        crate::sync::runner::atomic_write(
            path,
            &serde_json::to_vec(self).map_err(|e| e.to_string())?,
        )
    }

    pub fn automatic_due(&self, now: u64) -> bool {
        self.last_attempt == 0
            || now
                .checked_sub(self.last_attempt)
                .is_none_or(|elapsed| elapsed >= DAY)
    }

    pub fn result(&self) -> Option<CheckResult> {
        evaluate(self.release.as_ref()?, VERSION, std::env::consts::ARCH).ok()
    }

    pub fn should_notify(&mut self, result: &CheckResult) -> bool {
        let Some(release) = result.available() else {
            return false;
        };
        if self.last_notified.as_deref() == Some(&release.version) {
            return false;
        }
        self.last_notified = Some(release.version.clone());
        true
    }
}

pub fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

async fn fetch(
    client: &reqwest::Client,
    endpoint: &str,
    cache: &Cache,
) -> Result<(Metadata, Option<String>), Error> {
    let mut request = client
        .get(endpoint)
        .header("Accept", "application/vnd.github+json")
        .header("X-GitHub-Api-Version", "2022-11-28");
    if let Some(etag) = cache.etag.as_ref().filter(|_| cache.result().is_some()) {
        if let Ok(value) = reqwest::header::HeaderValue::from_str(etag) {
            request = request.header(reqwest::header::IF_NONE_MATCH, value);
        }
    }
    let mut response = request.send().await.map_err(|_| Error::Network)?;
    match response.status().as_u16() {
        304 => {
            return cache
                .release
                .clone()
                .filter(|_| cache.result().is_some())
                .map(|release| (release, cache.etag.clone()))
                .ok_or(Error::InvalidRelease)
        }
        403 | 429 => return Err(Error::RateLimited),
        404 => return Err(Error::NoRelease),
        200 => {}
        _ => return Err(Error::Network),
    }
    if response
        .content_length()
        .is_some_and(|size| size > MAX_METADATA as u64)
    {
        return Err(Error::TooLarge);
    }
    let etag = response
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|h| h.to_str().ok())
        .filter(|s| s.len() < 2000)
        .map(str::to_owned);
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| Error::Network)? {
        if bytes.len().saturating_add(chunk.len()) > MAX_METADATA {
            return Err(Error::TooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    let mut metadata: Metadata =
        serde_json::from_slice(&bytes).map_err(|_| Error::InvalidRelease)?;
    if let Some(body) = &mut metadata.body {
        *body = body.chars().take(12_000).collect();
    }
    Ok((metadata, etag))
}

/// Called on a dedicated thread. The checkpoint precedes network I/O so even
/// failures do not cause repeated automatic requests after restarting.
pub fn check(mut cache: Cache, path: &Path) -> (Cache, Result<CheckResult, Error>) {
    cache.last_attempt = now();
    let _ = cache.save(path);
    let result = (|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| Error::Network)?;
        let client = reqwest::Client::builder()
            .https_only(true)
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .user_agent(format!("FNSync/{VERSION}"))
            .build()
            .map_err(|_| Error::Network)?;
        let (metadata, etag) = runtime.block_on(fetch(&client, ENDPOINT, &cache))?;
        let result = evaluate(&metadata, VERSION, std::env::consts::ARCH)?;
        cache.release = Some(metadata);
        cache.etag = etag;
        Ok(result)
    })();
    let _ = cache.save(path);
    (cache, result)
}

#[cfg(test)]
mod tests;
