local truncate = require("maki.truncate")
local output_limits = require("maki.output_limits")
local grep_view = require("grep_view")

local NO_MATCHES = "No files found"
local COUNT_TOTAL = "%d %s in %d %s"
local COUNT_LINE = "%s: %d"
local LIMIT_NOTE = "[limit of %d reached, %d more %s from %d %s not shown]"
local CUT_NOTE =
  "[%d %s cut at %d bytes, the `...` at the end is not in the file. Use read with limit=1 on a line for more of it]"
local MIN_PER_CALL_LIMIT = 1
local MAX_PER_CALL_LIMIT = 1000

local function plural(n, word)
  return n == 1 and word or word .. "s"
end

local opts = maki.api.register_options(output_limits.extend({
  search_result_limit = {
    default = 100,
    min = 10,
    desc = "Max match groups per search. A call's `limit` param overrides it.",
  },
  max_line_bytes = { default = 500, min = 80, desc = "Truncate lines the model sees at this many bytes." },
}))

local function has_context(groups)
  for _, group in ipairs(groups) do
    if #group.lines > 1 then
      return true
    end
  end
  return false
end

local function count_cut_lines(entries)
  local cut = 0
  for _, entry in ipairs(entries) do
    for _, group in ipairs(entry.groups) do
      for _, line in ipairs(group.lines) do
        if line.cut then
          cut = cut + 1
        end
      end
    end
  end
  return cut
end

local function format_llm_output(entries)
  local parts = {}
  for i, entry in ipairs(entries) do
    if i > 1 then
      parts[#parts + 1] = ""
    end
    parts[#parts + 1] = entry.path .. ":"
    local ctx = has_context(entry.groups)
    for gi, group in ipairs(entry.groups) do
      if gi > 1 and ctx then
        parts[#parts + 1] = "  --"
      end
      for _, line in ipairs(group.lines) do
        local sep = line.is_match and ":" or " "
        parts[#parts + 1] = string.format("  %d%s %s", line.line_nr, sep, line.text)
      end
    end
  end
  return table.concat(parts, "\n")
end

local function format_counts(counts)
  local total = 0
  local parts = { "" }
  for _, file in ipairs(counts) do
    total = total + file.matches
    parts[#parts + 1] = COUNT_LINE:format(file.path, file.matches)
  end
  parts[1] = COUNT_TOTAL:format(total, plural(total, "matching line"), #counts, plural(#counts, "file"))
  return table.concat(parts, "\n"), parts[1]
end

local function count_matches(entries)
  local matches = 0
  for _, entry in ipairs(entries) do
    for _, group in ipairs(entry.groups) do
      for _, line in ipairs(group.lines) do
        if line.is_match then
          matches = matches + 1
        end
      end
    end
  end
  return string.format("%d matches in %d %s", matches, #entries, plural(#entries, "file"))
end

maki.api.register_prompt_hint({
  slot = "tool_usage",
  content = "- Use the **grep** tool when searching for specific content across files.",
})

maki.api.register_tool({
  name = "grep",
  permission = "fs_read",
  kind = "search",
  description = [[Search file contents using regex.

- Respects .gitignore.
- Results grouped by file, sorted by modification time.
- Prefer speculative parallel searches over sequential rounds of glob+grep.
- Do NOT wrap the pattern in quotes. Do NOT double-escape (e.g. `\[` not `\\[`).
- Multi-line matching is auto-enabled when the pattern contains `\n`, `(?s)`, or `(?m)`.
- Do not use grep for structural code queries, it's error-prone. Use the `python` tool with `tree_sitter`.]],

  schema = {
    type = "object",
    properties = {
      pattern = { type = "string", description = "Regex pattern", required = true },
      path = { type = "string", description = "Directory to search in (default: cwd)" },
      include = {
        type = "string",
        description = "File glob filter (e.g. *.c, or !**/tests/** to leave files out)",
        alias = "glob",
      },
      exclude = {
        type = "string",
        description = "Regex; skip matching lines that also match it (e.g. ^\\s*//)",
      },
      context_before = { type = "integer", description = "Context lines before match" },
      context_after = { type = "integer", description = "Context lines after match" },
      limit = { type = "integer", description = "Max match groups to return" },
      count = { type = "boolean", description = "Return how many lines match in each file instead of the lines" },
    },
  },

  header = grep_view.header,

  restore = function(_input, output, _is_error, ctx)
    local entries = grep_view.parse_llm_output(output)
    if #entries == 0 then
      return nil
    end
    return grep_view.build_view(entries, ctx)
  end,

  handler = function(input, ctx)
    local pattern = input.pattern
    if not pattern then
      return { llm_output = "error: pattern is required", is_error = true }
    end
    pattern = pattern:gsub('"$', "")

    local max_lines, max_bytes = output_limits.resolve(opts, ctx)

    if input.count then
      local counts, count_err =
        maki.fs.grep_count(pattern, { path = input.path, include = input.include, exclude = input.exclude })
      if not counts then
        return { llm_output = "error: " .. tostring(count_err), is_error = true }
      end
      if #counts == 0 then
        return { llm_output = NO_MATCHES }
      end
      local llm_output, total = format_counts(counts)
      return { llm_output = truncate(llm_output, max_lines, max_bytes), annotation = total }
    end

    local limit = math.max(MIN_PER_CALL_LIMIT, math.min(input.limit or opts.search_result_limit, MAX_PER_CALL_LIMIT))

    local max_line_bytes = output_limits.line_bytes(opts, ctx)

    local entries, err, omitted = maki.fs.grep(pattern, {
      path = input.path,
      include = input.include,
      exclude = input.exclude,
      context_before = input.context_before or 0,
      context_after = input.context_after or 0,
      limit = limit,
      max_line_bytes = max_line_bytes,
    })

    if not entries then
      return { llm_output = "error: " .. tostring(err), is_error = true }
    end

    if #entries == 0 then
      return { llm_output = NO_MATCHES }
    end

    for _, entry in ipairs(entries) do
      ctx:record_read(entry.path)
    end

    local llm_output = format_llm_output(entries)
    llm_output = truncate(llm_output, max_lines, max_bytes)
    local cut = count_cut_lines(entries)
    if cut > 0 then
      llm_output = llm_output .. "\n\n" .. CUT_NOTE:format(cut, plural(cut, "line"), max_line_bytes)
    end
    if omitted then
      local groups, files = omitted.groups, omitted.files
      local note = string.format(LIMIT_NOTE, limit, groups, plural(groups, "match group"), files, plural(files, "file"))
      llm_output = llm_output .. "\n\n" .. note
    end

    return {
      llm_output = llm_output,
      body = grep_view.build_view(entries, ctx),
      annotation = count_matches(entries),
    }
  end,
})
