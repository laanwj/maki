-- What the task tool runs, from input checks to the prompt loop. A background
-- task is the same call moved off its turn, so it shares all of it.
--
-- Structured-output story: the subagent gets a session-local structured_output
-- tool whose handler validates the result and keeps it in `capture`. Invalid
-- input is an inline tool error the model can fix in the same run. This plugin
-- owns structured output and subagent concurrency. Rust exposes primitives only
-- (`maki.agent.session`, `maki.json.schema_validator`, `maki.async.semaphore`).

local STRUCTURED_OUTPUT_NAME = "structured_output"
local STRUCTURED_OUTPUT_DESCRIPTION = "Report your final result. Call it exactly once when your task is complete."
local STRUCTURED_OUTPUT_ACK = "Output recorded."
local STRUCTURED_OUTPUT_PROMPT_SUFFIX = "\n\nWhen finished, call the structured_output tool with your final result."
local MAX_NUDGES = 2
local MAX_SCHEMA_ERRORS = 3
local SCHEMA_COMPILE_ERROR = "invalid output_schema"
local SCHEMA_ROOT_ERROR = "output_schema must have type object"
local STRUCTURED_MISSING_ERROR = "subagent finished without calling structured_output"
local STRUCTURED_INVALID_ERROR = "subagent result does not match output_schema"
local SUMMARY_MISSING_ERROR = "subagent finished without providing a summary"
local NUDGE_MISSING =
  "You did not call the structured_output tool. Call it now with your final result matching its input schema."
local NUDGE_SUMMARY =
  "You finished your work but did not provide a summary. Reply with a concise summary of what you did and found."
local ASSIGNED_MODEL_CONTEXT = "model `%s`, assigned to the %s tier: "
local INVALID_INPUT_PREFIX =
  "Input does not match the required schema. Fix the errors and call structured_output again:\n"

local TIERS = { strong = true, medium = true, weak = true }
local INVALID_DEFAULT_TIER = 'plugins.task.default_tier: invalid model tier "%s" (expected: strong, medium, weak)'

local Runner = {}

local opts = maki.api.register_options({
  max_concurrent = { default = 8, min = 1, desc = "Max concurrently running subagents." },
  live = { default = true, desc = "Show what the subagent is doing on the task row while it runs." },
  live_lines = {
    default = 4,
    min = 1,
    desc = "Lines the live card gives to calls and streamed text, under its status line. Values above 12 are cut to 12.",
  },
  allow_background = {
    default = true,
    desc = "Expose a `background` input that pushes subagent results to the chat when they finish.",
  },
  allow_model = {
    default = false,
    desc = "Expose a `model` input that overrides the subagent model. Only enable if you trust callers to pick an exact model themselves.",
  },
  default_tier = {
    type = "string",
    desc = "Model tier (`strong`, `medium` or `weak`) of a subagent whose task names none, capped at the session model's tier. Unset, it runs on the session model.",
  },
})

if opts.default_tier and not TIERS[opts.default_tier] then
  error(string.format(INVALID_DEFAULT_TIER, opts.default_tier), 0)
end

local tier_when_omitted = opts.default_tier and string.format('the "%s" tier', opts.default_tier) or "current model"

local schema = {
  type = "object",
  required = { "description", "prompt" },
  additionalProperties = false,
  properties = {
    description = {
      type = "string",
      description = "Short (3-5 words) description of the task",
    },
    prompt = {
      type = "string",
      description = "Detailed task prompt for the agent",
    },
    subagent_type = {
      type = "string",
      description = 'Subagent type: "research" (read-only, default) or "general" (can modify files)',
    },
    model_tier = {
      type = "string",
      description = "Model tier (optional, omit to use "
        .. tier_when_omitted
        .. ', capped at current tier):\n- "strong" (e.g. Opus): Deep reasoning, complex architecture, subtle bugs, most critical sections. ~5x cost of medium.\n- "medium" (e.g. Sonnet): Balanced. Refactors, features, multi-file changes.\n- "weak" (e.g. Haiku): Fast/cheap. Search, summarize, boilerplate, simple edits.',
    },
    thinking = {
      type = { "string", "integer" },
      description = "Thinking: off|adaptive|minimal|low|medium|high|xhigh|max|int budget. Omit to inherit parent; capped at parent.",
    },
    output_schema = {
      type = "object",
      description = 'JSON Schema the subagent\'s final result must match, e.g. { "type": "object", "properties": { "summary": { "type": "string" } }, "required": [ "summary" ] }. Nested schemas must be objects, never bare type strings. When set, the result is returned as a validated JSON string.',
    },
  },
}

-- Only advertise `model` when the plugin opts in: it costs tokens in every
-- task schema, and an off-by-default flag keeps the common path lean.
if opts.allow_model then
  schema.properties.model = {
    type = "string",
    description = 'Exact model spec, e.g. "ollama/glm-5.2". You tell maki the model; maki will not guess. Overrides model_tier.',
  }
end

if opts.allow_background then
  schema.properties.background = {
    type = "boolean",
    description = "Run in the background. The result arrives as a message. Set to true unless your next step needs the result. Launch all in one batch. Never sleep or poll, end your turn when idle.",
    needs_background = true,
  }
end

Runner.allow_background = opts.allow_background
Runner.live = opts.live
Runner.live_lines = opts.live_lines
Runner.schema = schema

-- The status row texts for the phases of `prepare`, set on the buf init.lua
-- hands in, so a child that hangs names the step it is on.
Runner.STATUS_RESOLVING = "resolving the model"
Runner.STATUS_TOOLS = "listing the tools"
Runner.STATUS_PROMPT = "building the system prompt"

local function set_status(status, text)
  if status then
    status:set_lines({ { { text, "dim" } } })
  end
end

local slots = maki.async.semaphore(opts.max_concurrent)

-- {on_wait} runs only when every slot is taken, right before the call parks
-- for one.
function Runner.acquire_slot(on_wait)
  local permit = slots:try_acquire()
  if permit then
    return permit
  end
  on_wait()
  return slots:acquire()
end

-- Provider context slots. A local inference server keeps one loaded context
-- per running conversation, and `max_contexts` in providers.toml says how
-- many it can host. One slot is held for a subagent's whole run, the way
-- `slots` above holds one per task, so siblings on the same provider queue
-- instead of evicting each other's cache. A subagent spawned by one that
-- already holds the slot rides under the same permit: waiting for its own
-- would hang the parent that is waiting on its child.
local context_slots = {}

local CONTEXT_PERMIT_RELEASED = "context slot permit already released"

-- One tree per acquired slot: the permit and every holder riding under it,
-- so the slot frees only when the last of them is done.
local function context_release(state, holder, tree)
  local released = false
  return {
    release = function()
      if released then
        error(CONTEXT_PERMIT_RELEASED, 2)
      end
      released = true
      if state.holders[holder] == tree then
        state.holders[holder] = nil
      end
      tree.refs = tree.refs - 1
      if tree.refs == 0 then
        tree.permit:release()
      end
    end,
  }
end

-- {holder} is the subagent's session id, {parent} the task id its call runs
-- under: "main" at the top level, the parent subagent's own id one level
-- down, which is what makes a nested run ride instead of queue. Ungated
-- providers answer nil. {on_wait} runs only while every slot for the
-- provider is taken, right before the call parks for one.
function Runner.acquire_context(spec: string?, holder: string, parent: string, on_wait: () -> ())
  local slug = spec and spec:match("^([^/]+)")
  local limit = slug and maki.provider.max_contexts(slug)
  if not limit or limit < 1 then
    return nil
  end
  local state = context_slots[slug]
  if not state then
    state = { sem = maki.async.semaphore(limit), holders = {} }
    context_slots[slug] = state
  end
  local tree = state.holders[parent]
  if tree then
    state.holders[holder] = tree
    tree.refs = tree.refs + 1
    return context_release(state, holder, tree)
  end
  local permit = state.sem:try_acquire()
  if not permit then
    on_wait()
    permit = state.sem:acquire()
  end
  tree = { permit = permit, refs = 1 }
  state.holders[holder] = tree
  return context_release(state, holder, tree)
end

local function bounded_errors(errors)
  local out = {}
  for i = 1, math.min(#errors, MAX_SCHEMA_ERRORS) do
    out[i] = errors[i]
  end
  return table.concat(out, "\n")
end

function Runner.prepare(input, ctx, status)
  local subagent_type = input.subagent_type or "research"
  if subagent_type ~= "research" and subagent_type ~= "general" then
    return nil, "unknown subagent type: " .. subagent_type
  end

  -- Compile early: a bad schema costs zero tokens. Models often leave out
  -- the root type, and tool inputs are always objects, so fill it in
  -- instead of bouncing the call.
  local validator
  local output_schema = input.output_schema
  if output_schema then
    if (output_schema.type or "object") ~= "object" then
      return nil, SCHEMA_ROOT_ERROR
    end
    output_schema.type = "object"
    local compile_err
    validator, compile_err = maki.json.schema_validator(output_schema)
    if compile_err then
      return nil, SCHEMA_COMPILE_ERROR .. ": " .. compile_err
    end
  end

  local model, model_err = maki.agent.resolve_model(ctx, {
    tier = input.model_tier or opts.default_tier,
    spec = opts.allow_model and input.model or nil,
  })
  if model_err then
    return nil, model_err
  end
  set_status(status, Runner.STATUS_TOOLS)

  local audience = subagent_type == "research" and "research_sub" or "general_sub"
  local prompt_id = subagent_type == "research" and "research" or "general"
  local tool_defs, tools_err = maki.agent.tools(ctx, {
    audience = audience,
    spec = model.spec,
    mcp = true,
  })
  if tools_err then
    return nil, tools_err
  end
  set_status(status, Runner.STATUS_PROMPT)

  local system, system_err = maki.agent.system_prompt(ctx, {
    prompt_id = prompt_id,
    instructions = true,
    tools = tool_defs,
  })
  if system_err then
    return nil, system_err
  end

  local capture = validator and {} or nil
  local local_tools
  if validator then
    local_tools = {
      [STRUCTURED_OUTPUT_NAME] = {
        description = STRUCTURED_OUTPUT_DESCRIPTION,
        input_schema = output_schema,
        handler = function(value)
          local errs = validator:validate(value)
          if errs then
            capture.last_errors = bounded_errors(errs)
            return nil, INVALID_INPUT_PREFIX .. capture.last_errors
          end
          capture.value = value
          return STRUCTURED_OUTPUT_ACK
        end,
      },
    }
  end

  return {
    options = {
      model_spec = model.spec,
      system = system,
      tools = tool_defs,
      local_tools = local_tools,
      audience = audience,
      mcp = true,
      name = input.description,
      thinking = input.thinking,
    },
    message = input.prompt .. (validator and STRUCTURED_OUTPUT_PROMPT_SUFFIX or ""),
    capture = capture,
    -- The user may have made the assignment long ago and logged out of its
    -- provider since. Naming it turns a bare 401 into something they can fix.
    error_context = model.assigned_tier and string.format(ASSIGNED_MODEL_CONTEXT, model.spec, model.assigned_tier)
      or "",
  }
end

-- Nudges go on the same card, so its counts carry over from the first prompt.
function Runner.run(sess, prepared, card)
  local prompt_opts = Runner.live and { view = card, lines = Runner.live_lines } or nil
  local capture = prepared.capture
  local result, err = sess:prompt(prepared.message, prompt_opts)
  local retries = 0
  while not err and retries < MAX_NUDGES do
    if capture and not capture.value then
      retries = retries + 1
      result, err = sess:prompt(NUDGE_MISSING, prompt_opts)
    elseif not capture and result.text == "" then
      retries = retries + 1
      result, err = sess:prompt(NUDGE_SUMMARY, prompt_opts)
    else
      break
    end
  end

  if err then
    err = prepared.error_context .. err
    -- A result alongside the error means the run was cut short after
    -- streaming some text, and half a transcript beats a bare error.
    if result then
      return {
        llm_output = "sub-agent interrupted (" .. err .. "). Partial output:\n" .. result.text,
        is_error = true,
      }
    end
    return { llm_output = "sub-agent error: " .. err, is_error = true }
  end
  if capture and not capture.value then
    local msg = capture.last_errors and (STRUCTURED_INVALID_ERROR .. ":\n" .. capture.last_errors)
      or STRUCTURED_MISSING_ERROR
    return { llm_output = msg, is_error = true }
  end
  if not capture and result.text == "" then
    return { llm_output = SUMMARY_MISSING_ERROR, is_error = true }
  end
  return { llm_output = capture and maki.json.encode(capture.value) or result.text, format = "markdown" }
end

return Runner
