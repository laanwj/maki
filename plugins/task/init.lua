-- This plugin owns the /tasks picker over the subagents spawned here:
-- picker.lua registers the command and the keymap when this file is loaded, so
-- the two cannot be enabled apart and left pointing at each other's absence.

local ToolView = require("maki.tool_view")
local output_limits = require("maki.output_limits")
require("jobs")
require("picker")
require("stop")

local Runner = require("runner")
-- Steering is for parents that chose background delegation, the rest should
-- not pay for the tool's definition.
if Runner.allow_background then
  require("message")
end

local DEFAULT_OUTPUT_LINES = 3
-- A task waiting for a slot has no subagent yet, so this is the one frame the
-- plugin draws on the card itself.
local WAIT_FRAME = { { { "waiting for a free subagent slot", "dim" } } }
local WAITING_FOR_CONTEXT = "waiting for a free context slot on %s"
local RUNNING_ON = "running on %s"
local RUNNING_INHERITED = "running on the parent model"
local STATUS_OPENING = "opening the session"
local STATUS_FINISHED = "finished"
local STATUS_FAILED = "failed"
local STATUS_STOPPED = "stopped"
local MOVED_RECEIPT = "Subagent %s"
-- The runtime tail names task_stop beside the id tag; the plugin's own line
-- anchors task_message there, where the model first learns the id.
local STEER_NOTE = ". Message it with task_message while it runs"
local FOREGROUND_NOTE = "[Could not start in the background (%s). Ran in the foreground.]"

local description = [[Launch an autonomous subagent to perform tasks independently. Best combined with batch.

Subagent types (set via `subagent_type`):
- `research` (default): Read-only tools. For codebase exploration or gathering context.
- `general`: Full tool access. For delegating implementation work.

Notes:
1. Launch multiple tasks concurrently when possible.
2. The agent's result is not visible to the user. Summarize it in your response.
3. Each invocation starts fresh - inline any needed context into the prompt.
4. Tell it to return concise summaries with file:line refs, not full file contents.
]]

local examples = {
  {
    description = "Find auth middleware",
    prompt = "Search the codebase for authentication middleware. Return file paths and a summary of how auth is implemented.",
    model_tier = "weak",
  },
}

-- Standalone runs render markdown on the Rust side (format = "markdown").
-- This mirrors it for restore, batch children and a row that drew a card.
local function result_body(output, is_error, ctx)
  local tol = ctx:tool_output_lines()
  return ToolView.restore_markdown(output, is_error, {
    max_lines = (tol and tol.task) or DEFAULT_OUTPUT_LINES,
    keep = "head",
    max_line_bytes = output_limits.DEFAULT_MAX_LINE_BYTES,
  })
end

local function handler(input, ctx)
  -- One status buf for the whole run, attached in the first slice and only
  -- mutated afterwards. A fresh buf per phase needs every attach to reach
  -- its surface, and a call that moved before queuing sends the later ones
  -- nowhere, freezing its row at a stale phase. One buf, registered once
  -- before anything can move, keeps every phase visible wherever it first
  -- landed: the transcript row, the batch's composed view, or a moved
  -- call's tab, all of which render the buf they hold.
  local status = maki.ui.buf({ scratch = true })
  status:line({ { Runner.STATUS_RESOLVING, "dim" } })
  ctx:live_buf(status)

  local prepared, prepare_err = Runner.prepare(input, ctx, status)
  if prepare_err then
    return { llm_output = prepare_err, is_error = true }
  end

  status:set_lines({ { { STATUS_OPENING, "dim" } } })

  -- Opened before the slot wait, so a moved task waiting for a slot can
  -- already take messages: they ride with its first prompt.
  local sess, sess_err = maki.agent.session(ctx, prepared.options)
  if sess_err then
    return { llm_output = prepared.error_context .. sess_err, is_error = true }
  end

  -- One report the UI can list the task by, naming the session so the
  -- status row lands on the session's own tab. A nested call (a task in a
  -- batch) has no parts of its own — the batch reports it — and set_parts
  -- answers with an error there, which is expected and ignored.
  local function report_as_part(stable, body)
    ctx:set_parts({
      {
        id = sess:id(),
        name = input.description,
        tool = "task",
        status = stable,
        body = body,
      },
    })
  end
  report_as_part("working", status)

  local function receipt()
    local note = Runner.allow_background and STEER_NOTE or ""
    return string.format(MOVED_RECEIPT, prepared.options.name) .. note
  end

  -- pcall so a raised error cannot leak the permit or the session: left to
  -- the garbage collector it keeps the subagent's event relay alive on an
  -- idle VM.
  local foreground_note, permit, context_permit
  local run_in_background = Runner.allow_background and input.background == true
  local ok, out = pcall(function()
    -- A background task moves before it waits for a slot, so a full house
    -- never holds the model's turn. Once moved it still queues for a slot
    -- like any other task. A blocking task only gets its hook once it holds
    -- a slot. Moving fails where background work is off (a zero
    -- --background-timeout), and then the task simply runs blocking.
    if run_in_background then
      ctx:on_background(receipt)
      local moved, move_err = ctx:background()
      if not moved then
        foreground_note = string.format(FOREGROUND_NOTE, tostring(move_err))
      end
    end

    -- Each wait overwrites the row with what it waits on, and each grant
    -- overwrites it in turn, so the row always names the phase it is in.
    permit = Runner.acquire_slot(function()
      status:set_lines(WAIT_FRAME, { head = #WAIT_FRAME })
    end)

    if not run_in_background then
      ctx:on_background(receipt)
    end
    local model_spec = prepared.options.model_spec
    context_permit = Runner.acquire_context(model_spec, sess:id(), ctx:task_id(), function()
      local frame = { { { string.format(WAITING_FOR_CONTEXT, model_spec:match("^([^/]+)")), "dim" } } }
      status:set_lines(frame, { head = #frame })
    end)

    -- The child that runs streams in its own task row; the status row says
    -- what it runs on, so a queued sibling is never mistaken for one.
    local frame = {
      { { model_spec and string.format(RUNNING_ON, model_spec) or RUNNING_INHERITED, "dim" } },
    }
    status:set_lines(frame, { head = #frame })

    return Runner.run(sess, prepared, status)
  end)

  sess:close(ok and out or { llm_output = tostring(out), is_error = true })
  if permit then
    permit:release()
  end
  if context_permit then
    context_permit:release()
  end
  -- The last phase names the outcome, wherever the status row is on screen,
  -- and the part's report settles the session's tab with it.
  local cancelled = ctx:cancelled()
  local failed = not ok or out.is_error
  local final = cancelled and STATUS_STOPPED or failed and STATUS_FAILED or STATUS_FINISHED
  if not Runner.live then
    status:set_lines({ { { final, "dim" } } })
  end
  report_as_part(cancelled and "cancelled" or failed and "error" or "done", status)
  if not ok then
    error(out, 0)
  end
  -- A good run hands the row back empty, so it needs a body. A failed one
  -- keeps its card, and the host writes the error under it, so a body would
  -- show that error twice.
  if not out.is_error then
    out.body = result_body(out.llm_output, out.is_error, ctx)
  end
  if foreground_note then
    out.llm_output = foreground_note .. "\n\n" .. out.llm_output
  end
  return out
end

local function header(input)
  return input.description
end

local function restore(_input, output, is_error, ctx)
  return result_body(output, is_error, ctx)
end

maki.api.register_tool({
  name = "task",
  description = description,
  kind = "execute",
  audiences = { "main", "workflow" },
  examples = examples,
  schema = Runner.schema,
  handler = handler,
  header = header,
  restore = restore,
})
