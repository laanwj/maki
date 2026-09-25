-- The webfetch tool's display, shared between the plugin (single-process)
-- and the brain-side view (split mode).

local ToolView = require("maki.tool_view")

local M = {}

function M.view_opts(ctx)
  local tol = ctx:tool_output_lines()
  return { max_lines = (tol and tol.web) or 3, keep = "head" }
end

function M.header(input)
  local buf = maki.ui.buf()
  local spans = { { input.url or "", "tool" } }
  if input.format and input.format ~= "markdown" then
    spans[#spans + 1] = { " [" .. input.format .. "]", "dim" }
  end
  buf:line(spans)
  return buf
end

function M.restore(output, ctx)
  return ToolView.restore(output, M.view_opts(ctx))
end

return M
