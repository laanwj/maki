-- The index tool's display, shared between the plugin (single-process, where
-- the tool renders itself) and the brain-side view (split mode, where the
-- output text is the whole record that crosses the wire).

local ToolView = require("maki.tool_view")
local shorten_path = require("maki.shorten_path")
local indexer = require("indexer")

local TRUNCATED_SUFFIX = indexer.TRUNCATED_SUFFIX
local TRUNCATED_INFIX = " more truncated]"

local M = {}

function M.view_opts(ctx)
  local tol = ctx:tool_output_lines()
  return { max_lines = (tol and tol.index) or 0, keep = "head" }
end

function M.header(input)
  local buf = maki.ui.buf()
  buf:line({ { shorten_path(input.path or ""), "path" } })
  return buf
end

local function split_trailing_range(line)
  local pos = line:find(" %[%d[%d%-,]*%]$")
  if not pos then
    return nil, nil
  end
  return line:sub(1, pos - 1), line:sub(pos + 1)
end

local function is_section_header(line)
  if line:sub(1, 1) == " " then
    return false
  end
  local trimmed = line:match("^(.-)%s*$")
  if trimmed:sub(-1) == ":" then
    return true
  end
  local body = split_trailing_range(trimmed)
  return body ~= nil and body:sub(-1) == ":"
end

local function infer_line_meta(line)
  if line == "" then
    return nil
  end
  if is_section_header(line) then
    local body, range = split_trailing_range(line)
    if range then
      return { tag = "section", body = body .. " ", range = range }
    end
    return { tag = "section" }
  end
  if
    line:sub(-#TRUNCATED_SUFFIX) == TRUNCATED_SUFFIX
    or (line:match("^%s*%[") and line:sub(-#TRUNCATED_INFIX) == TRUNCATED_INFIX)
  then
    return { tag = "dim" }
  end
  local body, range = split_trailing_range(line)
  if range then
    return { body = body, range = range }
  end
  return nil
end

local function render_skeleton(view, text, meta)
  local hl_entries = {}
  for line_nr, line in ipairs(maki.split(text:gsub("\n+$", ""), "\n")) do
    local m = (meta and meta[line_nr]) or infer_line_meta(line)
    if line == "" then
      view:append("")
    elseif m and m.tag == "section" then
      if m.range then
        view:append({ { m.body, "section" }, { m.range, "line_nr" } })
      else
        view:append({ { line, "section" } })
      end
    elseif m and m.tag == "dim" then
      view:append({ { line, "dim" } })
    elseif m and m.range then
      view:append({ { m.body }, { " " }, { m.range, "line_nr" } })
      hl_entries[#hl_entries + 1] = { idx = #view.all_lines, text = m.body, range = m.range }
    else
      view:append({ { line } })
      hl_entries[#hl_entries + 1] = { idx = #view.all_lines, text = line }
    end
  end
  return hl_entries
end

local function apply_highlights(view, hl_entries, ext)
  if #hl_entries == 0 then
    return
  end
  local texts = {}
  for _, e in ipairs(hl_entries) do
    texts[#texts + 1] = e.text
  end
  local highlighted = maki.ui.highlight(table.concat(texts, "\n"), ext, { independent = true })
  if not highlighted then
    return
  end
  for i, e in ipairs(hl_entries) do
    local hl_spans = highlighted[i]
    if hl_spans then
      local new_line = {}
      for _, span in ipairs(hl_spans) do
        new_line[#new_line + 1] = span
      end
      if e.range then
        new_line[#new_line + 1] = { " " }
        new_line[#new_line + 1] = { e.range, "line_nr" }
      end
      view:update_line(e.idx, new_line)
    end
  end
  view:flush()
end

local function render(view, skeleton, line_meta, ext)
  local hl_entries = render_skeleton(view, skeleton, line_meta)
  view:finish()

  if ext then
    maki.async.run(function()
      apply_highlights(view, hl_entries, ext)
    end)
  end
end

function M.build_view(skeleton, ctx, ext, line_meta)
  local buf = maki.ui.buf()
  local view = ToolView.new(buf, M.view_opts(ctx))
  buf:on("click", function()
    view:toggle()
  end)
  render(view, skeleton, line_meta, ext)
  return buf
end

-- Brain-side: renders the output text into the live buf the view's start
-- published. A directory answer is a plain name list, which the skeleton
-- render passes through unmarked.
function M.render_into(buf, output, opts, ext)
  local view = ToolView.new(buf, opts)
  buf:on("click", function()
    view:toggle()
  end)
  render(view, output, nil, ext)
  return buf
end

return M
