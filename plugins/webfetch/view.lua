-- Brain-side view for the executor's webfetch tool: the body only exists
-- once the call ends, so done fills the live buf from the output text.

local ToolView = require("maki.tool_view")
local webfetch_view = require("webfetch_view")

maki.api.register_tool_view({
  tool = "webfetch",

  start = function(input, ctx)
    local buf = maki.ui.buf()
    ctx:live_buf(buf)
    return { buf = buf, opts = webfetch_view.view_opts(ctx) }, webfetch_view.header(input)
  end,

  done = function(state, _, output, _)
    ToolView.populate(state.buf, output, state.opts)
  end,
})
