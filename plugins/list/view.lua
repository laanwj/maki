-- Brain-side view for the executor's list tool: the listing only exists once
-- the call ends, so done fills the live buf from the output text.

local dir_listing = require("maki.dir_listing")
local ToolView = require("maki.tool_view")

-- Executor paths are not brain-local, so the header shows them raw instead
-- of shortening them against the brain's cwd.
local function header(input)
  local buf = maki.ui.buf()
  buf:line({ { input.path or "", "path" } })
  return buf
end

maki.api.register_tool_view({
  tool = "list",

  start = function(input, ctx)
    local buf = maki.ui.buf()
    ctx:live_buf(buf)
    return { buf = buf, opts = dir_listing.opts(ctx) }, header(input)
  end,

  done = function(state, _, output, _)
    ToolView.populate(state.buf, output, state.opts)
  end,
})
