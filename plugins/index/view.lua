-- Brain-side view for the executor's index tool: the skeleton only exists
-- once the call ends, so done renders it into the live buf.

local index_view = require("index_view")

-- Executor paths are not brain-local, so the header shows them raw instead
-- of shortening them against the brain's cwd.
local function header(input)
  local buf = maki.ui.buf()
  buf:line({ { input.path or "", "path" } })
  return buf
end

maki.api.register_tool_view({
  tool = "index",

  start = function(input, ctx)
    local buf = maki.ui.buf()
    ctx:live_buf(buf)
    return { buf = buf, opts = index_view.view_opts(ctx) }, header(input)
  end,

  done = function(state, input, output, is_error)
    if is_error then
      state.buf:set_lines({ output })
      return
    end
    local ext = (input.path or ""):match("%.([^%.]+)$") or ""
    index_view.render_into(state.buf, output, state.opts, ext)
  end,
})
