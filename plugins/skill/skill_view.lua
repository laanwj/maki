-- The skill tool's display, shared between the plugin (single-process, where
-- the tool renders itself) and the brain-side view (split mode, where the
-- output text is the whole record that crosses the wire).

local shorten_path = require("maki.shorten_path")
local ToolView = require("maki.tool_view")
local helpers = require("skill_helpers")

local parse_output = helpers.parse_output

local M = {}

function M.view_opts(ctx)
  local tol = ctx:tool_output_lines()
  return { max_lines = (tol and tol.other) or 3, keep = "head" }
end

-- Renders a skill listing into an existing buf. Nil-false when the text is
-- not a skill listing, so callers fall back to the plain restore.
function M.populate_output(buf, output, opts)
  local location, content = parse_output(output)
  if not location then
    return nil
  end

  local view = ToolView.new(buf, opts)
  buf:on("click", function()
    view:toggle()
  end)
  view:set_highlight(content, location:match("%.([^%.]+)$") or "md")
  view:finish()
  return true
end

-- Live call and restore both draw from the llm text, so the two views
-- cannot drift. Nil when the text is not a skill listing.
function M.build(output, ctx)
  local location = parse_output(output)
  if not location then
    return nil
  end
  local buf = maki.ui.buf()
  if not M.populate_output(buf, output, M.view_opts(ctx)) then
    return nil
  end

  local header = maki.ui.buf()
  header:line({ { shorten_path(location), "path" } })
  return { body = buf, header = header }
end

return M
