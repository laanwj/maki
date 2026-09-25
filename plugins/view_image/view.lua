-- Brain-side view for the executor's view_image tool: the caption is the
-- whole display (the image itself goes to the model, never to the screen).

local ToolView = require("maki.tool_view")

-- Executor paths are not brain-local, so the header shows them raw instead
-- of shortening them against the brain's cwd.
local function header(input)
  local buf = maki.ui.buf()
  buf:line({ { input.path or "", "path" } })
  return buf
end

maki.api.register_tool_view({
  tool = "view_image",

  start = function(input, ctx)
    local buf = maki.ui.buf()
    ctx:live_buf(buf)
    return { buf = buf }, header(input)
  end,

  done = function(state, _, output, _)
    ToolView.populate(state.buf, output, { max_lines = 10, keep = "head" })
  end,
})
