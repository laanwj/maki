//! Placement of Lua code when the brain and executor run separately.

use crate::error::PluginError;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PluginRole {
    Brain,
    Executor,
}

impl PluginRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Brain => "brain",
            Self::Executor => "executor",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum HostRole {
    SingleProcess,
    Brain,
    Executor,
}

impl HostRole {
    pub fn is_executor(self) -> bool {
        matches!(self, Self::Executor)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::SingleProcess => "single-process",
            Self::Brain => "brain",
            Self::Executor => "executor",
        }
    }

    pub(crate) fn executor_gate(self, what: &str) -> Option<mlua::Error> {
        self.is_executor().then(|| executor_gate_error(what))
    }

    pub(crate) fn brain_gate(self, what: &str) -> Option<mlua::Error> {
        matches!(self, Self::Brain)
            .then(|| mlua::Error::runtime(format!("{what}: not available in brain-role plugins")))
    }
}

pub(crate) fn current(lua: &mlua::Lua) -> HostRole {
    lua.app_data_ref::<HostRole>()
        .map(|role| *role)
        .unwrap_or(HostRole::SingleProcess)
}

pub(crate) fn executor_gate_error(what: &str) -> mlua::Error {
    mlua::Error::runtime(format!("{what}: not available in executor-role plugins"))
}

pub(crate) fn manifest_role(
    plugin: &str,
    manifest: &toml::Value,
) -> Result<Option<PluginRole>, PluginError> {
    let Some(role) = manifest.get("role") else {
        return Ok(None);
    };
    let Some(role) = role.as_str() else {
        return Err(PluginError::InvalidRole {
            plugin: plugin.into(),
            message: "role must be a string".into(),
        });
    };
    match role {
        "brain" => Ok(Some(PluginRole::Brain)),
        "executor" => Ok(Some(PluginRole::Executor)),
        other => Err(PluginError::InvalidRole {
            plugin: plugin.into(),
            message: format!("unknown role {other:?} (valid: \"brain\", \"executor\")"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_roles_are_typed() {
        let manifest: toml::Value = toml::from_str("role = \"executor\"").unwrap();
        assert_eq!(
            manifest_role("plugin", &manifest).unwrap(),
            Some(PluginRole::Executor)
        );
        let invalid: toml::Value = toml::from_str("role = \"other\"").unwrap();
        assert!(manifest_role("plugin", &invalid).is_err());
    }
}
