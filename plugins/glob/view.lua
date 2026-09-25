-- Brain-side view for the executor's glob tool: the result list only exists
-- once the call ends, so done fills the live buf from the output text. The
-- lines are already relative, the executor shortened them against its own
-- workspace before they crossed the wire.

local glob_view = require("glob_view")
local ToolView = require("maki.tool_view")

-- Executor paths are not brain-local, so the header shows them raw instead
-- of shortening them against the brain's cwd.
local function header(input)
  local buf = maki.ui.buf()
  local spans = { { input.pattern or "", "tool" } }
  if input.path then
    spans[#spans + 1] = { " in ", "dim" }
    spans[#spans + 1] = { input.path, "path" }
  end
  buf:line(spans)
  return buf
end

maki.api.register_tool_view({
  tool = "glob",

  start = function(input, ctx)
    local buf = maki.ui.buf()
    ctx:live_buf(buf)
    return { buf = buf, opts = glob_view.view_opts(ctx) }, header(input)
  end,

  done = function(state, _, output, _)
    ToolView.populate(state.buf, output, state.opts)
  end,
})
