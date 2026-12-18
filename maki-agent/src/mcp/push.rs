//! The brain-owned configuration carried by an executor initialize handshake.
//! The executor never substitutes its own filesystem or package discovery for
//! missing push state.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use maki_config::{Config, Effect, expand_env};
use serde::{Deserialize, Serialize};

use super::config::{DEFAULT_TIMEOUT_MS, McpConfig, RawTransport};
use super::error::McpError;
use super::executor::EXECUTOR_SERVER_NAME;

pub type ModuleSources = BTreeMap<String, String>;
const MODULE_MAX_DEPTH: usize = 32;
const MODULE_MAX_ENTRIES: usize = 1024;

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExecutorPush {
    pub builtins: Vec<String>,
    pub options: BTreeMap<String, serde_json::Map<String, serde_json::Value>>,
    pub deny: Vec<DenyRule>,
    /// The brain's stored folder-trust verdict, not a request to ask again.
    pub trusted: bool,
    pub plugins: Vec<PluginPush>,
    pub lua_modules: ModuleSources,
    /// stdio MCP servers the executor should spawn as downstream children.
    /// Environment values are already expanded by the brain.
    pub mcp_servers: Vec<StdioServerPush>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StdioServerPush {
    pub name: String,
    pub command: Vec<String>,
    #[serde(default)]
    pub environment: BTreeMap<String, String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub startup_timeout_ms: Option<u64>,
    #[serde(default)]
    pub always_load: bool,
}

fn default_true() -> bool {
    true
}

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

/// Extracts enabled stdio MCP servers from the brain's config for delegation
/// to the executor. Environment values are expanded here, on the brain, so the
/// executor does not need the same process environment.
pub fn build_mcp_servers(config: &McpConfig) -> Result<Vec<StdioServerPush>, McpError> {
    let mut servers = Vec::new();
    for (name, raw) in &config.mcp {
        if name == EXECUTOR_SERVER_NAME {
            continue;
        }
        let RawTransport::Stdio(stdio) = &raw.transport else {
            continue;
        };
        if !raw.enabled {
            continue;
        }
        let mut environment = BTreeMap::new();
        for (key, value) in &stdio.environment {
            let expanded = expand_env(value).map_err(|var| {
                McpError::Config(format!(
                    "server '{name}' environment '{key}': environment variable '{var}' is unset or empty"
                ))
            })?;
            environment.insert(key.clone(), expanded);
        }
        servers.push(StdioServerPush {
            name: name.clone(),
            command: stdio.command.clone(),
            environment,
            enabled: raw.enabled,
            timeout_ms: raw.timeout,
            startup_timeout_ms: raw.startup_timeout,
            always_load: raw.always_load,
        });
    }
    servers.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(servers)
}

impl ExecutorPush {
    pub fn validate(&self) -> Result<(), McpError> {
        validate_module_sources(&self.lua_modules)
            .map_err(|error| McpError::Config(error.to_string()))?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DenyRule {
    pub tool: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PluginPush {
    pub name: String,
    pub source: String,
}

/// Builds the executor half from config the brain has already validated. Only
/// `autoload/executor/*.lua` is a pushable source location; packages and brain
/// plugins are never re-read under an assumed manifest layout.
pub fn build(config: &Config, trusted: bool) -> Result<ExecutorPush, McpError> {
    let config_dir = maki_storage::paths::config_dir().map_err(|error| {
        McpError::Config(format!(
            "cannot resolve the global config directory: {error}"
        ))
    })?;
    build_from(config, trusted, &config_dir)
}

pub fn build_from(
    config: &Config,
    trusted: bool,
    config_dir: &Path,
) -> Result<ExecutorPush, McpError> {
    if let Some(package) = config.plugins.packages.first() {
        return Err(McpError::Config(format!(
            "executor split cannot push third-party package {package:?}; executor packages are not supported"
        )));
    }
    let mut builtins: Vec<String> = config
        .plugins
        .names
        .iter()
        .filter(|name| !maki_config::is_brain_role_builtin(name))
        .cloned()
        .collect();
    builtins.sort();
    builtins.dedup();
    let options = config
        .plugins
        .opts
        .iter()
        .filter(|(name, _)| builtins.contains(name))
        .map(|(name, options)| (name.clone(), options.clone()))
        .collect();
    let mut deny: Vec<DenyRule> = config
        .permissions
        .rules
        .iter()
        .filter(|rule| rule.effect == Effect::Deny)
        .map(|rule| DenyRule {
            tool: rule.tool.to_string(),
            scope: rule.scope.clone(),
        })
        .collect();
    deny.sort_by(|left, right| {
        left.tool
            .cmp(&right.tool)
            .then_with(|| left.scope.cmp(&right.scope))
    });
    Ok(ExecutorPush {
        builtins,
        options,
        deny,
        trusted,
        plugins: collect_plugins(config_dir)?,
        lua_modules: collect_lua_modules(config_dir)?,
        mcp_servers: Vec::new(),
    })
}

fn collect_plugins(config_dir: &Path) -> Result<Vec<PluginPush>, McpError> {
    let files = read_optional_dir(&config_dir.join("autoload").join("executor"))?;
    let mut sources = Vec::new();
    for path in files {
        if path.extension().and_then(|extension| extension.to_str()) != Some("lua") {
            continue;
        }
        let name = path
            .file_stem()
            .and_then(|name| name.to_str())
            .ok_or_else(|| {
                McpError::Config(format!("plugin file name is not UTF-8: {}", path.display()))
            })?
            .to_owned();
        let source = fs::read_to_string(&path).map_err(|error| {
            McpError::Config(format!(
                "cannot read executor plugin {}: {error}",
                path.display()
            ))
        })?;
        sources.push((path, PluginPush { name, source }));
    }
    sources.sort_by(|left, right| left.0.cmp(&right.0));
    if let Some(duplicate) = duplicate_name(sources.iter().map(|(_, plugin)| plugin.name.as_str()))
    {
        return Err(McpError::Config(format!(
            "multiple executor plugins are named {duplicate:?}"
        )));
    }
    Ok(sources.into_iter().map(|(_, plugin)| plugin).collect())
}

fn module_alias(relative: &str) -> Option<String> {
    let base = relative.strip_suffix(".lua")?;
    let base = base.strip_suffix("/init").unwrap_or(base);
    (!base.is_empty()).then(|| base.replace('/', "."))
}

fn validate_module_sources(modules: &ModuleSources) -> Result<(), String> {
    let mut aliases = BTreeMap::new();
    for relative in modules.keys() {
        let path = Path::new(relative);
        let valid = !relative.is_empty()
            && !relative.contains('\\')
            && relative.split('/').all(|segment| !segment.is_empty())
            && path.extension().and_then(|extension| extension.to_str()) == Some("lua")
            && path
                .components()
                .all(|component| matches!(component, std::path::Component::Normal(_)));
        let Some(alias) = valid.then(|| module_alias(relative)).flatten() else {
            return Err(format!("invalid executor Lua module path: {relative:?}"));
        };
        if let Some(previous) = aliases.insert(alias.clone(), relative) {
            return Err(format!(
                "multiple executor Lua modules resolve to {alias:?}: {previous:?} and {relative:?}"
            ));
        }
    }
    Ok(())
}

fn collect_lua_modules(config_dir: &Path) -> Result<ModuleSources, McpError> {
    let root = config_dir.join("lua");
    let mut modules = ModuleSources::new();
    let mut pending = vec![(root.clone(), 0usize)];
    let mut visited = 0usize;
    while let Some((dir, depth)) = pending.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound && dir == root => {
                continue;
            }
            Err(error) => {
                return Err(McpError::Config(format!(
                    "cannot read executor Lua module directory {}: {error}",
                    dir.display()
                )));
            }
        };
        let mut children = entries
            .map(|entry| {
                entry.map_err(|error| {
                    McpError::Config(format!(
                        "cannot read executor Lua module directory {}: {error}",
                        dir.display()
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        children.sort_by_key(|entry| entry.path());
        for entry in children.into_iter().rev() {
            visited += 1;
            if visited > MODULE_MAX_ENTRIES {
                return Err(McpError::Config(format!(
                    "executor Lua module tree exceeds {MODULE_MAX_ENTRIES} entries"
                )));
            }
            let file_type = entry.file_type().map_err(|error| {
                McpError::Config(format!(
                    "cannot inspect executor Lua module {}: {error}",
                    entry.path().display()
                ))
            })?;
            if file_type.is_dir() {
                if depth >= MODULE_MAX_DEPTH {
                    return Err(McpError::Config(format!(
                        "executor Lua module tree exceeds depth {MODULE_MAX_DEPTH}"
                    )));
                }
                pending.push((entry.path(), depth + 1));
                continue;
            }
            if !file_type.is_file()
                || entry
                    .path()
                    .extension()
                    .and_then(|extension| extension.to_str())
                    != Some("lua")
            {
                continue;
            }
            let relative = entry
                .path()
                .strip_prefix(&root)
                .expect("the traversal only visits entries below its root")
                .to_str()
                .ok_or_else(|| {
                    McpError::Config(format!(
                        "executor Lua module path is not UTF-8: {}",
                        entry.path().display()
                    ))
                })?
                .replace('\\', "/");
            let source = fs::read_to_string(entry.path()).map_err(|error| {
                McpError::Config(format!(
                    "cannot read executor Lua module {}: {error}",
                    entry.path().display()
                ))
            })?;
            modules.insert(relative, source);
        }
    }
    validate_module_sources(&modules).map_err(McpError::Config)?;
    Ok(modules)
}

fn read_optional_dir(path: &Path) -> Result<Vec<PathBuf>, McpError> {
    let entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(McpError::Config(format!(
                "cannot read {}: {error}",
                path.display()
            )));
        }
    };
    entries
        .map(|entry| {
            entry.map(|entry| entry.path()).map_err(|error| {
                McpError::Config(format!("cannot read {}: {error}", path.display()))
            })
        })
        .collect()
}

fn duplicate_name<'a>(mut names: impl Iterator<Item = &'a str>) -> Option<&'a str> {
    let mut seen = std::collections::BTreeSet::new();
    names.find(|name| !seen.insert(*name))
}

#[cfg(test)]
mod tests {
    use maki_config::{PermissionRule, PluginFileConfig, RawConfig, ToolKey};

    use super::*;

    fn config() -> Config {
        let mut raw = RawConfig::default();
        raw.plugins.insert(
            "bash".into(),
            PluginFileConfig {
                enabled: Some(false),
                ..Default::default()
            },
        );
        raw.plugins.insert(
            "read".into(),
            PluginFileConfig {
                opts: serde_json::Map::from_iter([("max_bytes".into(), 4096.into())]),
                ..Default::default()
            },
        );
        raw.into_config(&[]).unwrap()
    }

    #[test]
    fn builds_only_executor_state_deterministically() {
        let dir = tempfile::tempdir().unwrap();
        let autoload = dir.path().join("autoload/executor");
        fs::create_dir_all(&autoload).unwrap();
        fs::write(autoload.join("z.lua"), "-- z\n").unwrap();
        fs::write(autoload.join("a.lua"), "-- a\n").unwrap();
        fs::write(autoload.join("ignored.txt"), "not lua\n").unwrap();
        fs::create_dir_all(dir.path().join("autoload/brain")).unwrap();
        fs::write(dir.path().join("autoload/brain/ui.lua"), "-- brain\n").unwrap();
        fs::create_dir_all(dir.path().join("lua/nested")).unwrap();
        fs::write(dir.path().join("lua/helper.lua"), "return 'plain'").unwrap();
        fs::write(dir.path().join("lua/nested/helper.lua"), "return 'nested'").unwrap();
        fs::write(dir.path().join("lua/nested/not_lua.txt"), "ignored").unwrap();

        let mut config = config();
        config.permissions.rules.push(PermissionRule {
            tool: ToolKey::native("bash"),
            scope: Some("cargo *".into()),
            effect: Effect::Deny,
        });
        let push = build_from(&config, true, dir.path()).unwrap();
        assert_eq!(
            push.plugins
                .iter()
                .map(|p| p.name.as_str())
                .collect::<Vec<_>>(),
            ["a", "z"]
        );
        assert_eq!(
            push.lua_modules
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["helper.lua", "nested/helper.lua"]
        );
        assert_eq!(push.lua_modules["nested/helper.lua"], "return 'nested'");
        assert!(push.builtins.windows(2).all(|pair| pair[0] < pair[1]));
        assert!(push.builtins.contains(&"read".into()));
        assert!(!push.builtins.contains(&"bash".into()));
        assert!(!push.builtins.contains(&"task".into()));
        assert!(!push.builtins.contains(&"openrouter".into()));
        assert_eq!(push.options["read"]["max_bytes"], 4096);
        assert_eq!(push.deny.len(), 1);
        assert!(push.trusted);
    }

    #[test]
    fn exact_schema_roundtrips_and_rejects_unknown_fields() {
        let dir = tempfile::tempdir().unwrap();
        let push = build_from(&config(), false, dir.path()).unwrap();
        let value = serde_json::to_value(&push).unwrap();
        let decoded: ExecutorPush = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(decoded.builtins, push.builtins);
        assert_eq!(decoded.lua_modules, push.lua_modules);
        assert_eq!(decoded.mcp_servers, push.mcp_servers);
        let mut invalid = value;
        invalid["unexpected"] = true.into();
        assert!(serde_json::from_value::<ExecutorPush>(invalid).is_err());
    }

    #[test]
    fn stdio_server_push_roundtrips() {
        let push = StdioServerPush {
            name: "mdb".into(),
            command: vec!["uvx".into(), "mdb-mcp".into()],
            environment: BTreeMap::from([("KEY".into(), "value".into())]),
            enabled: true,
            timeout_ms: 30_000,
            startup_timeout_ms: Some(10_000),
            always_load: false,
        };
        let value = serde_json::to_value(&push).unwrap();
        let decoded: StdioServerPush = serde_json::from_value(value).unwrap();
        assert_eq!(decoded, push);
    }

    #[test]
    fn build_mcp_servers_extracts_only_enabled_stdio() {
        use super::super::config::{RawServerConfig, RawStdioFields, RawTransport};
        use std::collections::HashMap;

        let mut mcp = McpConfig::default();
        mcp.mcp.insert(
            "enabled-stdio".into(),
            RawServerConfig {
                enabled: true,
                timeout: 5000,
                startup_timeout: Some(2000),
                always_load: true,
                transport: RawTransport::Stdio(RawStdioFields {
                    command: vec!["run".into()],
                    environment: HashMap::new(),
                }),
            },
        );
        mcp.mcp.insert(
            "disabled-stdio".into(),
            RawServerConfig {
                enabled: false,
                timeout: 30_000,
                startup_timeout: None,
                always_load: false,
                transport: RawTransport::Stdio(RawStdioFields {
                    command: vec!["run".into()],
                    environment: HashMap::new(),
                }),
            },
        );
        mcp.mcp.insert(
            "http-server".into(),
            RawServerConfig {
                enabled: true,
                timeout: 30_000,
                startup_timeout: None,
                always_load: false,
                transport: RawTransport::Http(super::super::config::RawHttpFields {
                    url: "http://localhost:8080".into(),
                    headers: HashMap::new(),
                    oauth: None,
                    ca_file: None,
                }),
            },
        );
        mcp.mcp.insert(
            EXECUTOR_SERVER_NAME.into(),
            RawServerConfig {
                enabled: true,
                timeout: 30_000,
                startup_timeout: None,
                always_load: false,
                transport: RawTransport::Socket {
                    path: "/tmp/executor.sock".into(),
                },
            },
        );

        let servers = build_mcp_servers(&mcp).unwrap();
        assert_eq!(servers.len(), 1);
        assert_eq!(servers[0].name, "enabled-stdio");
        assert_eq!(servers[0].timeout_ms, 5000);
        assert_eq!(servers[0].startup_timeout_ms, Some(2000));
        assert!(servers[0].always_load);
    }

    #[test]
    fn module_paths_are_relative_and_module_aliases_do_not_collide() {
        for invalid in [
            "/absolute.lua",
            "../escape.lua",
            "dir//double.lua",
            "plain.txt",
        ] {
            let push = ExecutorPush {
                lua_modules: ModuleSources::from([(invalid.into(), String::new())]),
                ..Default::default()
            };
            assert!(push.validate().is_err(), "accepted {invalid}");
        }

        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("lua/helper")).unwrap();
        fs::write(dir.path().join("lua/helper.lua"), "return 1").unwrap();
        fs::write(dir.path().join("lua/helper/init.lua"), "return 2").unwrap();
        let error = build_from(&config(), false, dir.path())
            .unwrap_err()
            .to_string();
        assert!(error.contains("resolve to"), "{error}");
        assert!(error.contains("helper"), "{error}");
    }

    #[test]
    fn packages_fail_instead_of_becoming_arbitrary_lua_sources() {
        let mut config = config();
        config.plugins.packages.push("third-party".into());
        let dir = tempfile::tempdir().unwrap();
        let error = build_from(&config, false, dir.path())
            .unwrap_err()
            .to_string();
        assert!(error.contains("third-party"), "{error}");
        assert!(error.contains("not supported"), "{error}");
    }

    #[test]
    fn empty_push_is_empty_not_a_hidden_default_generation() {
        let push = ExecutorPush::default();
        assert!(push.builtins.is_empty());
        assert!(push.plugins.is_empty());
        assert!(push.lua_modules.is_empty());
        assert!(push.mcp_servers.is_empty());
    }
}
