//! Resources registered by a plugin for the executor's MCP endpoint.

use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};

use maki_agent::McpHandle;
use maki_lua_macro::{lua_fn, lua_table};
use mlua::{Function, Lua, Result as LuaResult, Table};

use crate::runtime::{RegisteredResource, ResourceStore};

#[derive(Clone, Default)]
pub(crate) struct ExecutorRoute(Arc<Mutex<Option<(McpHandle, PathBuf)>>>);

impl ExecutorRoute {
    pub(crate) fn replace(&self, target: Option<(McpHandle, PathBuf)>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = target;
    }

    pub(crate) fn get(&self) -> Option<(McpHandle, PathBuf)> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// Register {spec.uri}, served by {spec.read}. The callback receives the URI
/// and returns `(text, err)`. One provider per URI; a later registration by
/// the same host replaces the earlier one.
///
/// @param spec table `{ uri = string, read = function }`
/// @return
/// @example
/// maki.mcp.register_resource({
///   uri = "maki://example/current",
///   read = function(uri) return uri end,
/// })
#[lua_fn]
fn register_resource(lua: &Lua, #[ctx] plugin: Arc<str>, spec: Table) -> LuaResult<()> {
    if let Some(error) = crate::role::current(lua).brain_gate("register_resource") {
        return Err(error);
    }
    let uri: String = spec.get("uri")?;
    let read: Function = spec.get("read")?;
    if !uri.contains("://") {
        return Err(mlua::Error::runtime(format!(
            "register_resource: {uri:?} is not a scheme-qualified URI"
        )));
    }
    if uri.starts_with("file://") && !uri.starts_with("file:///") {
        return Err(mlua::Error::runtime(
            "register_resource: file:// resources need absolute paths",
        ));
    }
    let read = lua.create_registry_value(read)?;
    lua.app_data_mut::<ResourceStore>()
        .ok_or_else(|| mlua::Error::runtime("ResourceStore not initialized"))?
        .providers
        .insert(uri, RegisteredResource { plugin, read });
    Ok(())
}

lua_table! {
    /// MCP resource registration for executor-served state.
    "maki.mcp" => pub(crate) fn create_mcp_table(plugin: Arc<str>), DOCS [
        register_resource(plugin),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::role::HostRole;

    fn lua_with_mcp(role: HostRole) -> Lua {
        let lua = Lua::new();
        lua.set_app_data(role);
        lua.set_app_data(ResourceStore::default());
        lua.globals()
            .set("mcp", create_mcp_table(&lua, Arc::from("test")).unwrap())
            .unwrap();
        lua
    }

    fn register(lua: &Lua, uri: &str) -> mlua::Result<()> {
        lua.load(format!(
            "mcp.register_resource({{ uri = {uri:?}, read = function() return 'x' end }})"
        ))
        .exec()
    }

    #[test]
    fn replaces_by_uri_and_rejects_bare_paths() {
        let lua = lua_with_mcp(HostRole::Executor);
        register(&lua, "maki://one").unwrap();
        register(&lua, "maki://one").unwrap();
        register(&lua, "file:///workspace/one.txt").unwrap();
        assert_eq!(
            lua.app_data_ref::<ResourceStore>().unwrap().providers.len(),
            2
        );
        assert!(register(&lua, "relative/path").is_err());
        assert!(register(&lua, "file://relative").is_err());
    }

    #[test]
    fn brain_registration_is_loud() {
        let lua = lua_with_mcp(HostRole::Brain);
        let error = register(&lua, "maki://one").unwrap_err().to_string();
        assert!(error.contains("not available in brain-role"), "{error}");
    }
}
