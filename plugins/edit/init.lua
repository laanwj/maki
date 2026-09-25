local shorten_path = require("maki.shorten_path")
local fuzzy_replace = require("maki.fuzzy_replace")
local edit_view = require("edit_view")
local replace_lines = require("edit_helpers").replace_lines
local insert_after = require("edit_helpers").insert_after
local preserve_line_endings = require("edit_helpers").preserve_line_endings
local snippet = require("edit_helpers").snippet
local shift_note = require("edit_helpers").shift_note
local last_line_note = require("edit_helpers").last_line_note

local APPROX_NOTE = "matched approximately. Re-read the file before editing it again"

local function drift_suffix(labels)
  if #labels == 0 then
    return ""
  end
  return "; " .. table.concat(labels, ", ") .. " " .. APPROX_NOTE
end

-- A failed multiedit left the file alone, which the raw replace error never
-- says; the sibling-edit case is the one that surprises.
local NOTHING_WRITTEN_HINT = "no edits were written"

local EDIT_LINES_DESCRIPTION =
  [[Edit lines by number. Replaces lines from `start` to `end` (inclusive) with `new_string`. Use empty `new_string` to delete a range. `expect` is the current text of line `start`: line numbers from before your last edit of the file are stale, and a mismatch refuses the edit. Do not use with the batch tool.]]

local INSERT_LINES_DESCRIPTION =
  [[Insert `new_string` after line `line`, or at the top with 0. Only include new lines, never lines already in the file. Do not use with the batch tool.]]

local EDIT_DESCRIPTION = [[Replace an exact string match in a file.

- The old_string must appear exactly once unless replace_all is true.
- Read the file first to get exact content.
- When copying text from read output, do NOT include the line number prefix (e.g. `42: `) - only the content after it.
- Prefer this over write for targeted changes - it uses far fewer tokens.
- Use replace_all for renaming across a file.
- Never edit the same file in two calls of one batch: each call reads the file as the sibling call left it, not as you last read it. Use one multiedit call instead.
]]

local MULTIEDIT_DESCRIPTION = [[Make multiple find-and-replace edits to a single file atomically.
Prefer this over edit when making multiple changes to the same file.

- Read the file first to get exact content.
- old_string must match the file contents exactly, including all whitespace and indentation.
- Each edit must match exactly once unless replace_all is true. Use replace_all for renaming across a file.
- Edits are applied in sequence - each operates on the result of the previous. Ensure earlier edits don't affect text that later edits need to find.
- Never edit the same file in two calls of one batch: each call reads the file as the sibling call left it, so anchors composed from your last read go stale and the later call fails. Fold all of one file's changes into this call instead.
]]

local function apply_edit(path, transform)
  path = maki.fs.abspath(path)

  local before, read_err = maki.fs.read(path)
  if read_err then
    return nil, "read error: " .. tostring(read_err)
  end

  local after, transform_err = preserve_line_endings(before, transform)
  if transform_err then
    return nil, transform_err
  end

  local _, write_err = maki.fs.write(path, after)
  if write_err then
    return nil, "write error: " .. tostring(write_err)
  end

  return {
    path = path,
    before = before,
    after = after,
  }
end

local function diff_result(edit_result, summary)
  local shift = shift_note(edit_result.before, edit_result.after)
  return {
    llm_output = shift and summary .. "; " .. shift or summary,
    diff_path = edit_result.path,
    diff_before = edit_result.before,
    diff_after = edit_result.after,
    written_path = edit_result.path,
  }
end

local opts = maki.api.register_options({
  multiedit = { default = true, desc = "Provide the `multiedit` tool." },
  edit_lines = { default = true, desc = "Provide the `edit_lines` tool." },
  insert_lines = { default = false, desc = "Provide the opt-in `insert_lines` tool." },
})

local function register_tool_if(enabled, tool)
  if enabled then
    maki.api.register_tool(tool)
  end
end

local SEVERAL_EDITS_HINT = opts.multiedit and "Use multiedit for several edits."
  or "edit takes one old_string/new_string pair. Call it once per edit."

maki.api.register_tool({
  name = "edit",
  kind = "edit",
  mutable_path = "path",
  permission = "fs_write",
  permission_scopes = "path",
  audiences = { "main", "general_sub", "interpreter" },
  description = EDIT_DESCRIPTION,

  schema = {
    type = "object",
    properties = {
      path = {
        type = "string",
        description = "Absolute path to the file",
        required = true,
        alias = "file_path",
      },
      old_string = {
        type = "string",
        description = "Exact string to find (must match uniquely unless replace_all is true)",
        required = true,
        alias = "old",
        hint = SEVERAL_EDITS_HINT,
      },
      new_string = {
        type = "string",
        description = "Replacement string",
        required = true,
        alias = "new",
        hint = SEVERAL_EDITS_HINT,
      },
      replace_all = {
        type = "boolean",
        description = "Replace all occurrences (default false)",
      },
    },
  },

  header = edit_view.header,
  restore = edit_view.diff_restore(edit_view.blocks_edit),

  handler = function(input)
    local approximate = false
    local result, err = apply_edit(input.path, function(content)
      local replaced, replace_err, inexact =
        fuzzy_replace.replace(content, input.old_string, input.new_string, input.replace_all or false)
      approximate = inexact and true or false
      return replaced, replace_err
    end)
    if not result then
      return { llm_output = err, is_error = true }
    end

    return diff_result(
      result,
      "edited " .. shorten_path(result.path) .. drift_suffix(approximate and { "old_string" } or {})
    )
  end,
})

register_tool_if(opts.multiedit, {
  name = "multiedit",
  kind = "edit",
  mutable_path = "path",
  permission = "fs_write",
  permission_scopes = "path",
  start_annotation = "edits",
  audiences = { "main", "general_sub", "interpreter" },
  description = MULTIEDIT_DESCRIPTION,

  schema = {
    type = "object",
    properties = {
      path = {
        type = "string",
        description = "Absolute path to the file",
        required = true,
        alias = "file_path",
      },
      edits = {
        type = "array",
        description = "Array of edit operations to apply sequentially",
        required = true,
        items = {
          type = "object",
          properties = {
            old_string = {
              type = "string",
              description = "Exact string to find",
              required = true,
            },
            new_string = {
              type = "string",
              description = "Replacement string",
              required = true,
            },
            replace_all = {
              type = "boolean",
              description = "Replace all occurrences (default false)",
            },
          },
        },
      },
    },
  },

  header = edit_view.header,
  restore = edit_view.diff_restore(edit_view.blocks_multiedit),

  handler = function(input)
    local edits = input.edits
    if #edits == 0 then
      return { llm_output = "provide at least one edit", is_error = true }
    end

    local drifted = {}
    local result, err = apply_edit(input.path, function(content)
      for i, edit in ipairs(edits) do
        local replaced, replace_err, inexact =
          fuzzy_replace.replace(content, edit.old_string, edit.new_string, edit.replace_all or false)
        if replace_err then
          return nil,
            string.format(
              "edits[%d] (old_string %q): %s; %s",
              i - 1,
              snippet(edit.old_string),
              replace_err,
              NOTHING_WRITTEN_HINT
            )
        end
        if inexact then
          drifted[#drifted + 1] = string.format("edits[%d]", i - 1)
        end
        content = replaced
      end
      return content
    end)
    if not result then
      return { llm_output = err, is_error = true }
    end

    local n = #edits
    local s = n == 1 and "" or "s"
    return diff_result(
      result,
      string.format("applied %d edit%s to %s", n, s, shorten_path(result.path)) .. drift_suffix(drifted)
    )
  end,
})

register_tool_if(opts.edit_lines, {
  name = "edit_lines",
  kind = "edit",
  mutable_path = "path",
  permission = "fs_write",
  permission_scopes = "path",
  audiences = { "main", "general_sub", "interpreter" },
  description = EDIT_LINES_DESCRIPTION,

  schema = {
    type = "object",
    properties = {
      path = {
        type = "string",
        description = "Absolute path to the file",
        required = true,
        alias = "file_path",
      },
      start = {
        type = "integer",
        description = "First line (1-indexed)",
        required = true,
      },
      ["end"] = {
        type = "integer",
        description = "Last line, inclusive",
        required = true,
      },
      expect = {
        type = "string",
        description = "Current text of line `start`, indentation optional",
        required = true,
      },
      new_string = {
        type = "string",
        description = "Replacement text",
        required = true,
      },
    },
  },

  header = edit_view.header,
  restore = edit_view.diff_restore(edit_view.blocks_edit_lines),

  handler = function(input)
    local result, err = apply_edit(input.path, function(content)
      return replace_lines(content, input.start, input["end"], input.new_string, input.expect)
    end)
    if not result then
      return { llm_output = err, is_error = true }
    end
    local summary = string.format("replaced lines %d-%d in %s", input.start, input["end"], shorten_path(result.path))
    local last_line = last_line_note(result.before, input.start, input["end"])
    return diff_result(result, last_line and summary .. "; " .. last_line or summary)
  end,
})

register_tool_if(opts.insert_lines, {
  name = "insert_lines",
  kind = "edit",
  mutable_path = "path",
  permission = "fs_write",
  permission_scopes = "path",
  audiences = { "main", "general_sub", "interpreter" },
  description = INSERT_LINES_DESCRIPTION,

  schema = {
    type = "object",
    properties = {
      path = {
        type = "string",
        description = "Absolute path to the file",
        required = true,
        alias = "file_path",
      },
      line = {
        type = "integer",
        description = "Line number to insert after (1-indexed). Use 0 to insert at the top.",
        required = true,
      },
      new_string = {
        type = "string",
        description = "Text to insert",
        required = true,
      },
    },
  },

  header = edit_view.header,
  restore = edit_view.diff_restore(edit_view.blocks_insert_lines),

  handler = function(input)
    local result, err = apply_edit(input.path, function(content)
      return insert_after(content, input.line, input.new_string)
    end)
    if not result then
      return { llm_output = err, is_error = true }
    end
    return diff_result(result, string.format("inserted after line %d in %s", input.line, shorten_path(result.path)))
  end,
})
