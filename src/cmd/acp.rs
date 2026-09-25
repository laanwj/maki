use std::env;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use color_eyre::Result;
use color_eyre::eyre::{Context, bail};

use maki_acp::ProjectStack;
use maki_agent::mcp;
use maki_agent::tools::ToolRegistry;
use maki_config::project::{self, ProjectDecision, TrustAnswer, TrustMode, policy_grant};
use maki_config::{Config, load_env_files};
use maki_lua::{InitFiles, Interaction, PluginHost};
use maki_storage::StateDir;

use crate::cli::Cli;
use crate::interrupt::Interrupt;
use crate::provider_scripts;
use crate::setup;

const ACP_SPLIT_UNSUPPORTED: &str = "ACP does not support brain/executor split mode; unset --executor-socket/MAKI_EXECUTOR_SOCKET or disable [mcp.executor]";

fn reject_split(
    cwd: &Path,
    project_config: &maki_config::ProjectConfig,
    override_path: Option<PathBuf>,
) -> Result<()> {
    let (mut config, _) = mcp::config::load_config(cwd, project_config.clone());
    if mcp::config::prepare_executor_socket(&mut config, override_path)?.is_some() {
        bail!(ACP_SPLIT_UNSUPPORTED);
    }
    Ok(())
}

async fn load_stack(
    cli: &Cli,
    trust: &ProjectDecision,
) -> Result<(PluginHost, Config, Vec<String>)> {
    let mut plugin_host = PluginHost::start(
        Arc::clone(ToolRegistry::global_arc()),
        Interaction::None,
        !cli.no_jit,
    )
    .context("initialize lua plugin host")?;

    let (config, warnings) = super::load_plugins(
        &mut plugin_host,
        cli.no_plugins,
        super::BuiltinFailure::Fatal,
        Interaction::None,
        |host, names, warnings| {
            warnings.extend(trust.warning.clone());
            let mut config = host
                .load_init_files(
                    InitFiles::resolve(&trust.project_config, cli.no_plugins),
                    warnings,
                )
                .context("load init.lua files")?
                .unwrap_or_default()
                .into_config(&names(host)?)
                .context("invalid config")?;
            cli.apply_tool_flags(&mut config.agent)?;
            config.validate()?;
            Ok(config)
        },
    )
    .await?;
    Ok((plugin_host, config, warnings))
}

pub async fn run(
    cli: &Cli,
    model_arg: Option<String>,
    yolo: bool,
    trust_mode: TrustMode,
    legacy_notice: Option<String>,
) -> Result<()> {
    // Taken before any `.env` loads, so a child for another folder never sees this one's.
    let child_env = env::vars_os().collect();
    let relay = env::var_os(maki_acp::RELAYED_ENV).is_none();
    let storage = StateDir::resolve().context("resolve data directory")?;
    maki_providers::model_registry::load(&storage);

    let cwd = env::current_dir().unwrap_or_else(|_| ".".into());
    let launch_dir = cwd.canonicalize().unwrap_or_else(|_| cwd.clone());
    let mut trust = project::resolve(&storage, &cwd, trust_mode);
    load_env_files(&trust.project_config);
    reject_split(
        &cwd,
        &trust.project_config,
        mcp::config::executor_socket_override_from_env(cli.executor_socket.clone()),
    )?;

    let (mut plugin_host, mut config, mut warnings) = load_stack(cli, &trust).await?;

    // The `trust.paths` policy lives in the config it gates, so a grant for the
    // launch folder means building once untrusted and again trusted, as the TUI
    // does. Dropping the old host joins its thread before `load_env_files`
    // touches the process env.
    if policy_grant(&trust.state, &config.trust).is_some() {
        trust = project::apply_answer(&storage, trust, TrustAnswer::Trust);
        plugin_host.begin_shutdown();
        ToolRegistry::global().clear_lua();
        drop(plugin_host);
        load_env_files(&trust.project_config);
        (plugin_host, config, warnings) = load_stack(cli, &trust).await?;
    }
    if let Err(error) = reject_split(
        &cwd,
        &trust.project_config,
        mcp::config::executor_socket_override_from_env(cli.executor_socket.clone()),
    ) {
        plugin_host.begin_shutdown();
        ToolRegistry::global().clear_lua();
        drop(plugin_host);
        return Err(error);
    }
    warnings.extend(provider_scripts::startup_warning());
    warnings.extend(legacy_notice);
    super::report_warnings(warnings);

    let timeouts = maki_providers::Timeouts::from(&config.provider);

    let (model, warning) =
        setup::resolve_model(model_arg.as_deref(), &config.provider, &storage).await?;
    super::report_warnings(Vec::from_iter(warning));
    setup::remember_thinking(&mut config.session_defaults, &storage);

    let _ = setup::init_logging(&config.storage, trust.project_config.config_root());
    setup::init_telemetry(&config.telemetry);
    setup::install_panic_log_hook();
    setup::warn_ignored_provider_fields();

    let prompt_slots = plugin_host.event_handle().collect_prompt_slots(None).await;

    let event_handle = plugin_host.event_handle();
    let interrupt = Interrupt::install();
    maki_acp::run(maki_acp::AcpParams {
        stack: ProjectStack {
            model,
            config: config.agent,
            timeouts,
            prompt_slots: Arc::new(prompt_slots),
            defaults: config.session_defaults,
            model_policy: Arc::new(config.provider.model_policy),
            plugin_rules: plugin_host.plugin_rules(),
            trust_policy: Arc::new(config.trust),
            yolo: yolo || config.always_yolo,
            on_session_end: Some(Arc::new(move |id, reason| {
                let handle = event_handle.clone();
                Box::pin(async move { handle.end_sessions([id], reason).await })
            })),
        },
        launch_dir,
        child_env,
        relay,
        trust_mode,
        storage,
        background: cli.background_wait().is_some(),
        host_prompt: cli.host_prompt(),
        commands: !cli.no_commands,
        stop: interrupt.stop(),
    })
    .await?;
    drop(plugin_host);
    interrupt.exit_if_caught();
    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;
    use maki_providers::test_support::isolated_home;

    use super::*;

    #[test]
    fn acp_rejects_cli_env_and_configured_split_declarations() {
        let _home = isolated_home();
        let cli = Cli::try_parse_from(["maki", "--executor-socket", "/tmp/acp-test.sock", "acp"])
            .unwrap();
        cli.check_run_path_flags().unwrap();
        let project = maki_config::ProjectConfig::discover(_home.path());
        assert!(
            reject_split(_home.path(), &project, cli.executor_socket)
                .unwrap_err()
                .to_string()
                .contains(ACP_SPLIT_UNSUPPORTED)
        );

        let config_dir = maki_storage::paths::config_dir().unwrap();
        std::fs::create_dir_all(&config_dir).unwrap();
        let config_path = config_dir.join("mcp.toml");
        std::fs::write(&config_path, "[mcp.executor]\npath = \"/tmp/acp.sock\"\n").unwrap();
        assert!(reject_split(_home.path(), &project, None).is_err());

        std::fs::write(
            &config_path,
            "[mcp.executor]\npath = \"/tmp/acp.sock\"\nenabled = false\n",
        )
        .unwrap();
        reject_split(_home.path(), &project, None).unwrap();

        std::fs::write(&config_path, "[mcp.executor]\ncommand = [\"child\"]\n").unwrap();
        let error = reject_split(
            _home.path(),
            &project,
            Some("/tmp/acp-override.sock".into()),
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("must use a socket path"), "{error}");
    }
}
