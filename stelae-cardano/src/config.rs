//! What the publisher reads before it opens a store.
//!
//! The node's lasting description is Dolos's own configuration file, read by
//! Dolos's own loader. What Dolos takes from an invocation instead — the
//! Mithril aggregator to trust — arrives here as values and is resolved the
//! way Dolos resolves it.

use std::path::{Path, PathBuf};

use dolos_cardano::networks::ResolvedNetwork;
use dolos_core::{
    config::{ConfigError, HistoryMode, RootConfig, DEFAULT_CONFIG_FILE},
    ChainError, Genesis,
};
use dolos_mithril::MithrilSource;
use serde::{Deserialize, Serialize};

/// Default per-run deadline for fetching missing anchor bodies (30 minutes).
pub const DEFAULT_ANCHORS_FETCH_DEADLINE_SECS: u64 = 1800;

/// Default deadline for gathering missing anchor bodies during backfill (2
/// hours).
pub const DEFAULT_ANCHORS_BACKFILL_DEADLINE_SECS: u64 = 7200;

/// Default `User-Agent` header sent when fetching off-chain anchor bodies.
pub const DEFAULT_ANCHORS_FETCH_USER_AGENT: &str = "stelae-publisher";

/// Default IPFS HTTP gateways used to resolve `ipfs://` and gateway anchor
/// URLs, matching Dolos's defaults.
pub fn default_anchors_fetch_gateways() -> Vec<String> {
    vec![
        "https://ipfs.io".to_owned(),
        "https://gateway.pinata.cloud".to_owned(),
    ]
}

/// Off-chain anchor fetcher settings, under `[anchors.fetch]` in the
/// publisher's configuration file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AnchorsFetchConfig {
    pub gateways: Vec<String>,
    pub user_agent: String,
    pub deadline_secs: u64,
}

impl Default for AnchorsFetchConfig {
    fn default() -> Self {
        Self {
            gateways: default_anchors_fetch_gateways(),
            user_agent: DEFAULT_ANCHORS_FETCH_USER_AGENT.to_owned(),
            deadline_secs: DEFAULT_ANCHORS_FETCH_DEADLINE_SECS,
        }
    }
}

/// Anchors backfill gather settings, under `[anchors.backfill]` in the
/// publisher's configuration file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AnchorsBackfillConfig {
    pub deadline_secs: u64,
}

impl Default for AnchorsBackfillConfig {
    fn default() -> Self {
        Self {
            deadline_secs: DEFAULT_ANCHORS_BACKFILL_DEADLINE_SECS,
        }
    }
}

/// Anchors publication settings, under `[anchors]` in the publisher's
/// configuration file. Disabled by default; `backfill_required` defaults to
/// `true` so live runs keep captured sets rather than starting a lineage on an
/// empty repository before the backfill runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct AnchorsConfig {
    pub enabled: bool,
    pub backfill_required: bool,
    pub fetch: AnchorsFetchConfig,
    pub backfill: AnchorsBackfillConfig,
}

impl Default for AnchorsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            backfill_required: true,
            fetch: AnchorsFetchConfig::default(),
            backfill: AnchorsBackfillConfig::default(),
        }
    }
}

/// The Dolos configuration together with publisher-only sections beside it.
#[derive(Debug, Clone, PartialEq)]
pub struct PublisherConfig {
    pub dolos: RootConfig,
    pub anchors: AnchorsConfig,
}

/// Load the configuration as Dolos does — `path`, else `./dolos.toml`, with
/// `DOLOS_` and `__` environment overrides — and refuse a network name the
/// catalog does not know. Publisher-only sections such as `[anchors]` are
/// accepted and parsed separately by [`load_publisher`].
// Dolos's own error, returned as its loader returns it.
#[allow(clippy::result_large_err)]
pub fn load(path: Option<&Path>) -> Result<RootConfig, ConfigError> {
    load_publisher(path).map(|loaded| loaded.dolos)
}

/// Load the Dolos configuration together with publisher-only sections such as
/// `[anchors]`.
#[allow(clippy::result_large_err)]
pub fn load_publisher(path: Option<&Path>) -> Result<PublisherConfig, ConfigError> {
    let target = path.unwrap_or(Path::new(DEFAULT_CONFIG_FILE));
    let mut table = match std::fs::read_to_string(target)
        .ok()
        .and_then(|text| text.parse::<toml::Table>().ok())
    {
        Some(table) if table.contains_key("anchors") => table,
        _ => {
            return load_dolos(path).map(|dolos| PublisherConfig {
                dolos,
                anchors: AnchorsConfig::default(),
            });
        }
    };

    let anchors: AnchorsConfig = table
        .remove("anchors")
        .expect("checked above")
        .try_into()
        .map_err(|error| ConfigError::invalid(["anchors"], format!("in `[anchors]`, {error}")))?;
    validate_anchors_fetch(&anchors.fetch)?;

    resolve_relative_genesis_paths(&mut table, target);
    let stripped = toml::to_string(&table)
        .map_err(|error| ConfigError::invalid(["anchors"], error.to_string()))?;
    let mut temp = tempfile::NamedTempFile::new()
        .map_err(|error| ConfigError::invalid(["anchors"], error.to_string()))?;
    std::io::Write::write_all(&mut temp, stripped.as_bytes())
        .map_err(|error| ConfigError::invalid(["anchors"], error.to_string()))?;

    let dolos = load_dolos(Some(temp.path())).map_err(|error| match error {
        ConfigError::Read { source, .. } => ConfigError::Read {
            path: target.to_path_buf(),
            source,
        },
        other => other,
    })?;
    Ok(PublisherConfig { dolos, anchors })
}

#[allow(clippy::result_large_err)]
fn validate_anchors_fetch(fetch: &AnchorsFetchConfig) -> Result<(), ConfigError> {
    if reqwest::header::HeaderValue::from_str(&fetch.user_agent).is_err() {
        return Err(ConfigError::invalid(
            ["anchors.fetch.user_agent"],
            "must be a valid HTTP header value",
        ));
    }
    for gateway in &fetch.gateways {
        let parsed = reqwest::Url::parse(gateway).ok();
        let valid = parsed.as_ref().is_some_and(|url| {
            (url.scheme() == "http" || url.scheme() == "https") && url.host().is_some()
        });
        if !valid {
            return Err(ConfigError::invalid(
                ["anchors.fetch.gateways"],
                format!("gateway {gateway:?} must be an http or https URL with a host"),
            ));
        }
    }
    Ok(())
}

#[allow(clippy::result_large_err)]
fn load_dolos(path: Option<&Path>) -> Result<RootConfig, ConfigError> {
    dolos_core::config::load_checked(path, |config| {
        ResolvedNetwork::resolve(&config.chain)
            .map(|_| ())
            .map_err(|error| ConfigError::invalid(["chain.network"], error.to_string()))
    })
    .map_err(|error| match error {
        ConfigError::MovedSections(moved) => {
            ConfigError::MovedSections(moved.into_iter().map(publisher_destination).collect())
        }
        error => error,
    })
}

/// Keep relative `[chain.cardano.genesis]` paths anchored to `target`'s
/// directory when a stripped copy is parsed through a temporary file.
fn resolve_relative_genesis_paths(table: &mut toml::Table, target: &Path) {
    let base: PathBuf = match target.parent() {
        Some(dir) if dir.is_absolute() => dir.to_path_buf(),
        Some(dir) if !dir.as_os_str().is_empty() => std::env::current_dir()
            .map(|cwd| cwd.join(dir))
            .unwrap_or_else(|_| dir.to_path_buf()),
        _ => match std::env::current_dir() {
            Ok(cwd) => cwd,
            Err(_) => return,
        },
    };
    let Some(genesis) = table
        .get_mut("chain")
        .and_then(toml::Value::as_table_mut)
        .and_then(|chain| chain.get_mut("cardano"))
        .and_then(toml::Value::as_table_mut)
        .and_then(|cardano| cardano.get_mut("genesis"))
        .and_then(toml::Value::as_table_mut)
    else {
        return;
    };
    for key in ["byron_path", "shelley_path", "alonzo_path", "conway_path"] {
        if let Some(toml::Value::String(raw)) = genesis.get_mut(key) {
            let p = Path::new(raw.as_str());
            if p.is_relative() {
                *raw = base.join(p).display().to_string();
            }
        }
    }
}

/// Where the publisher takes each section Dolos moved out of the file. A
/// section Dolos removed outright keeps Dolos's words.
const MOVED_TO_ARGUMENTS: [(&str, &str); 2] = [
    (
        "mithril",
        "`--mithril-aggregator` / `DOLOS_MITHRIL_AGGREGATOR` and `--mithril-genesis-vkey` / \
         `DOLOS_MITHRIL_GENESIS_VKEY`",
    ),
    (
        "stelae",
        "`--registry-user` / `DOLOS_STELAE_USER`, `DOLOS_STELAE_PASSWORD`, `DOLOS_STELAE_TOKEN` \
         and `--registry-credentials-file`",
    ),
];

/// Rewrites Dolos's remedy, which names `dolos` commands, as this
/// executable's; a section it does not know keeps Dolos's text.
fn publisher_destination(moved: String) -> String {
    MOVED_TO_ARGUMENTS
        .iter()
        .find(|(section, _)| moved.starts_with(&format!("[{section}]")))
        .map(|(section, destination)| format!("[{section}] moved to {destination}"))
        .unwrap_or(moved)
}

/// The chain's genesis: embedded for a known network, read from the
/// configured files and checked against the magic for a custom one.
pub fn genesis(config: &RootConfig) -> Result<Genesis, ChainError> {
    ResolvedNetwork::resolve(&config.chain)?.genesis()
}

/// A publisher configured to keep less than the full archive.
#[derive(Debug, thiserror::Error)]
#[error(
    "a Stelae snapshot publisher needs `history.mode = \"full\"`, but this configuration keeps {kept}: \
     Dolos publishes only from an archive that starts at the origin, so the first prune \
     would stall the lineage"
)]
pub struct PartialHistory {
    kept: &'static str,
}

/// Refuse a configuration whose archive does not keep every block.
///
/// Dolos refuses to cut a boundary from an archive whose first block is past
/// the origin, so a rolling window publishes until its first prune and then
/// fails every later publish.
pub fn require_full_history(config: &RootConfig) -> Result<(), PartialHistory> {
    match config.history.mode {
        HistoryMode::Full => Ok(()),
        HistoryMode::Rolling => Err(PartialHistory {
            kept: "a rolling window",
        }),
        HistoryMode::None => Err(PartialHistory { kept: "no archive" }),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum InputError {
    #[error(
        "a custom network has no default Mithril {what}; pass --mithril-{flag} (or set {env})"
    )]
    MissingMithril {
        what: &'static str,
        flag: &'static str,
        env: &'static str,
    },
}

/// The aggregator the invocation names, else the known network's.
pub fn mithril_aggregator(
    config: &RootConfig,
    aggregator: Option<String>,
) -> Result<String, InputError> {
    aggregator
        .or_else(|| {
            let network = ResolvedNetwork::resolve(&config.chain).ok()?;
            Some(network.known()?.mithril.aggregator.to_owned())
        })
        .ok_or(InputError::MissingMithril {
            what: "aggregator",
            flag: "aggregator",
            env: "DOLOS_MITHRIL_AGGREGATOR",
        })
}

/// The URL as logged or reported: userinfo works as Basic auth, so it never
/// reaches the logs or an error.
pub fn without_userinfo(url: &str) -> String {
    match reqwest::Url::parse(url) {
        Ok(mut url) => {
            let _ = url.set_username("");
            let _ = url.set_password(None);
            url.to_string()
        }
        Err(_) => "(unparseable URL)".to_owned(),
    }
}

/// The aggregator a backfill trusts: what the invocation names, else the
/// known network's.
pub fn mithril_source(
    config: &RootConfig,
    aggregator: Option<String>,
    genesis_vkey: Option<String>,
) -> Result<MithrilSource, InputError> {
    let catalog = ResolvedNetwork::resolve(&config.chain)
        .ok()
        .and_then(|network| network.known())
        .map(|network| &network.mithril);

    let aggregator = mithril_aggregator(config, aggregator)?;

    let genesis_vkey = genesis_vkey
        .or_else(|| catalog.map(|mithril| mithril.genesis_vkey.to_owned()))
        .ok_or(InputError::MissingMithril {
            what: "genesis key",
            flag: "genesis-vkey",
            env: "DOLOS_MITHRIL_GENESIS_VKEY",
        })?;

    Ok(MithrilSource {
        aggregator,
        genesis_vkey,
    })
}

#[cfg(test)]
mod tests {
    use dolos_cardano::networks::KnownNetwork;

    use super::*;

    #[test]
    fn a_logged_aggregator_drops_its_userinfo() {
        assert_eq!(
            without_userinfo("https://user:key@aggregator.invalid/aggregator"),
            "https://aggregator.invalid/aggregator"
        );
        assert_eq!(without_userinfo("not a url"), "(unparseable URL)");
    }

    fn config(document: &str) -> (tempfile::TempDir, Result<RootConfig, ConfigError>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");
        std::fs::write(&path, document).unwrap();
        let loaded = load(Some(&path));
        (dir, loaded)
    }

    #[test]
    fn a_known_network_loads_with_its_embedded_genesis() {
        let (_dir, loaded) = config(
            "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n",
        );
        let config = loaded.unwrap();
        assert_eq!(genesis(&config).unwrap().network_magic(), 2);
    }

    #[test]
    fn only_full_history_publishes() {
        let (_dir, loaded) = config(
            "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n",
        );
        require_full_history(&loaded.unwrap()).unwrap();

        for (history, kept) in [
            (
                "mode = \"rolling\"\nwindow = { unit = \"slot\", value = 432000 }",
                "a rolling window",
            ),
            ("mode = \"none\"", "no archive"),
        ] {
            let (_dir, loaded) = config(&format!(
                "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n[history]\n{history}\n"
            ));
            let error = require_full_history(&loaded.unwrap())
                .unwrap_err()
                .to_string();
            assert!(error.contains(kept), "{error}");
        }
    }

    #[test]
    fn an_unknown_network_is_refused_at_load() {
        let (_dir, loaded) = config(
            "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"nowhere\"\n",
        );
        let error = loaded.unwrap_err().to_string();
        assert!(error.contains("unknown network `nowhere`"), "{error}");
    }

    #[test]
    fn a_moved_section_names_the_publisher_input() {
        let (_dir, loaded) = config(
            "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n[snapshot]\nstate_epochs = [1]\n[mithril]\naggregator = \"http://aggregator\"\n[stelae]\nuser = \"publisher\"\n",
        );
        let error = loaded.unwrap_err().to_string();
        assert!(error.contains("[snapshot] is gone"), "{error}");
        assert!(error.contains("--mithril-aggregator"), "{error}");
        for input in [
            "--registry-user",
            "DOLOS_STELAE_USER",
            "DOLOS_STELAE_PASSWORD",
            "DOLOS_STELAE_TOKEN",
            "--registry-credentials-file",
        ] {
            assert!(error.contains(input), "{input}: {error}");
        }
        assert!(!error.contains("dolos "), "{error}");
    }

    #[test]
    fn the_image_smoke_inputs_load() {
        let image = Path::new(env!("CARGO_MANIFEST_DIR")).join("../.github/image");
        let config = load(Some(&image.join("preview-smoke.toml"))).unwrap();
        assert_eq!(genesis(&config).unwrap().network_magic(), 2);
    }

    #[test]
    fn mithril_defaults_from_the_catalog_and_the_invocation_wins() {
        let config = RootConfig::new(dolos_core::config::ChainConfig::known("preview"));
        let preview = KnownNetwork::by_name("preview").unwrap();

        let defaulted = mithril_source(&config, None, None).unwrap();
        assert_eq!(defaulted.aggregator, preview.mithril.aggregator);
        assert_eq!(defaulted.genesis_vkey, preview.mithril.genesis_vkey);

        let named = mithril_source(&config, Some("http://mirror".to_owned()), None).unwrap();
        assert_eq!(named.aggregator, "http://mirror");
        assert_eq!(named.genesis_vkey, preview.mithril.genesis_vkey);
    }

    #[test]
    fn a_custom_network_names_its_mithril_inputs() {
        let mut config = RootConfig::new(dolos_core::config::ChainConfig::known("preview"));
        config.chain.network = dolos_core::config::ChainConfig::CUSTOM.to_owned();

        let error = mithril_source(&config, None, None).unwrap_err().to_string();
        assert!(error.contains("--mithril-aggregator"), "{error}");

        let error = mithril_source(&config, Some("http://aggregator".to_owned()), None)
            .unwrap_err()
            .to_string();
        assert!(error.contains("--mithril-genesis-vkey"), "{error}");
    }

    #[test]
    fn anchors_defaults_off_and_loads_from_config() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");
        let base = "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n";

        std::fs::write(&path, base).unwrap();
        let default = load_publisher(Some(&path)).unwrap();
        assert!(!default.anchors.enabled);

        std::fs::write(&path, format!("{base}\n[anchors]\nenabled = true\n")).unwrap();
        let enabled = load_publisher(Some(&path)).unwrap();
        assert!(enabled.anchors.enabled);

        std::fs::write(&path, format!("{base}\n[anchors]\nunknown = 1\n")).unwrap();
        let err = load_publisher(Some(&path)).unwrap_err().to_string();
        assert!(err.contains("[anchors]"), "{err}");

        std::fs::write(&path, format!("{base}\n[anchors]\nenabled = \"yes\"\n")).unwrap();
        let err = load_publisher(Some(&path)).unwrap_err().to_string();
        assert!(err.contains("[anchors]"), "{err}");

        // Relative genesis paths stay anchored to the config file's directory.
        let custom = dir.path().join("custom.toml");
        std::fs::write(
            &custom,
            "compatibility = \"v2-beta.1\"\n\
             [chain]\nprotocol = \"cardano\"\nnetwork = \"custom\"\n\
             [chain.cardano]\nmagic = 42\nis_testnet = true\n\
             [chain.cardano.genesis]\n\
             byron_path = \"byron.json\"\n\
             shelley_path = \"shelley.json\"\n\
             alonzo_path = \"alonzo.json\"\n\
             conway_path = \"conway.json\"\n\
             [upstream]\npeer_address = \"peer.invalid:3001\"\n\
             [anchors]\nenabled = true\n",
        )
        .unwrap();
        let loaded = load_publisher(Some(&custom)).unwrap();
        assert!(loaded.anchors.enabled);
        let genesis_cfg = &loaded.dolos.chain.cardano.as_ref().unwrap().genesis;
        assert_eq!(genesis_cfg.shelley_path, dir.path().join("shelley.json"));
    }

    #[test]
    fn anchors_fetch_config_defaults_and_validates() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");
        let base = "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n";

        std::fs::write(&path, format!("{base}\n[anchors]\nenabled = true\n")).unwrap();
        let loaded = load_publisher(Some(&path)).unwrap();
        assert_eq!(
            loaded.anchors.fetch.gateways,
            default_anchors_fetch_gateways()
        );
        assert_eq!(
            loaded.anchors.fetch.user_agent,
            DEFAULT_ANCHORS_FETCH_USER_AGENT
        );
        assert_eq!(
            loaded.anchors.fetch.deadline_secs,
            DEFAULT_ANCHORS_FETCH_DEADLINE_SECS
        );

        std::fs::write(
            &path,
            format!(
                "{base}\n[anchors]\nenabled = true\n[anchors.fetch]\n\
                 gateways = [\"https://gw1.example\", \"http://gw2.example:8080\"]\n\
                 user_agent = \"custom-agent/1.0\"\n\
                 deadline_secs = 900\n"
            ),
        )
        .unwrap();
        let custom = load_publisher(Some(&path)).unwrap();
        assert_eq!(
            custom.anchors.fetch.gateways,
            vec!["https://gw1.example", "http://gw2.example:8080"]
        );
        assert_eq!(custom.anchors.fetch.user_agent, "custom-agent/1.0");
        assert_eq!(custom.anchors.fetch.deadline_secs, 900);

        // Explicit empty gateways disables IPFS resolution.
        std::fs::write(
            &path,
            format!("{base}\n[anchors]\nenabled = true\n[anchors.fetch]\ngateways = []\n"),
        )
        .unwrap();
        let empty = load_publisher(Some(&path)).unwrap();
        assert!(empty.anchors.fetch.gateways.is_empty());

        // Unknown field under [anchors.fetch] is refused.
        std::fs::write(
            &path,
            format!("{base}\n[anchors.fetch]\nunknown_key = true\n"),
        )
        .unwrap();
        assert!(load_publisher(Some(&path)).is_err());

        // Invalid gateway URL or invalid header value for user_agent is refused.
        for bad in [
            "[anchors.fetch]\ngateways = [\"ftp://gw.example\"]\n",
            "[anchors.fetch]\ngateways = [\"not a url\"]\n",
            "[anchors.fetch]\nuser_agent = \"bad\\r\\nagent\"\n",
        ] {
            std::fs::write(&path, format!("{base}\n{bad}")).unwrap();
            assert!(load_publisher(Some(&path)).is_err(), "{bad}");
        }
    }

    #[test]
    fn anchors_backfill_config_defaults_and_validates() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dolos.toml");
        let base =
            "compatibility = \"v2-beta.1\"\n[chain]\nprotocol = \"cardano\"\nnetwork = \"preview\"\n";

        // Absent [anchors]: backfill_required defaults to true, separate gather
        // deadline.
        std::fs::write(&path, base).unwrap();
        let default = load_publisher(Some(&path)).unwrap();
        assert!(default.anchors.backfill_required);
        assert_eq!(
            default.anchors.backfill.deadline_secs,
            DEFAULT_ANCHORS_BACKFILL_DEADLINE_SECS
        );
        assert_ne!(
            default.anchors.backfill.deadline_secs,
            default.anchors.fetch.deadline_secs
        );

        // Explicit [anchors] without backfill_required still defaults to true.
        std::fs::write(&path, format!("{base}\n[anchors]\nenabled = true\n")).unwrap();
        let enabled = load_publisher(Some(&path)).unwrap();
        assert!(enabled.anchors.backfill_required);
        assert_eq!(
            enabled.anchors.backfill.deadline_secs,
            DEFAULT_ANCHORS_BACKFILL_DEADLINE_SECS
        );

        // Explicit backfill_required = false and custom
        // [anchors.backfill].deadline_secs.
        std::fs::write(
            &path,
            format!(
                "{base}\n[anchors]\nenabled = true\nbackfill_required = false\n\
                 [anchors.fetch]\ndeadline_secs = 60\n\
                 [anchors.backfill]\ndeadline_secs = 900\n"
            ),
        )
        .unwrap();
        let custom = load_publisher(Some(&path)).unwrap();
        assert!(!custom.anchors.backfill_required);
        assert_eq!(custom.anchors.fetch.deadline_secs, 60);
        assert_eq!(custom.anchors.backfill.deadline_secs, 900);

        // Unknown field under [anchors.backfill] is refused.
        std::fs::write(
            &path,
            format!("{base}\n[anchors.backfill]\nunknown_key = true\n"),
        )
        .unwrap();
        assert!(load_publisher(Some(&path)).is_err());
    }
}
