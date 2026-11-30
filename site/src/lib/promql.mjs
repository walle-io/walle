// A small TextMate grammar for PromQL, enough to highlight the example queries in the docs.
// Shiki ships no PromQL grammar, so Expressive Code would otherwise warn and render plain text.
export default {
  name: "promql",
  scopeName: "source.promql",
  patterns: [
    { name: "comment.line.number-sign.promql", match: "#.*$" },
    { name: "string.quoted.double.promql", match: '"(?:[^"\\\\]|\\\\.)*"' },
    { name: "string.quoted.single.promql", match: "'(?:[^'\\\\]|\\\\.)*'" },
    {
      name: "constant.numeric.duration.promql",
      match: "\\b\\d+(?:ms|s|m|h|d|w|y)\\b",
    },
    { name: "constant.numeric.promql", match: "\\b\\d+(?:\\.\\d+)?\\b" },
    {
      name: "keyword.operator.word.promql",
      match:
        "\\b(?:by|without|on|ignoring|group_left|group_right|offset|bool|and|or|unless)\\b",
    },
    {
      name: "support.function.aggregation.promql",
      match:
        "\\b(?:sum|min|max|avg|group|stddev|stdvar|count|count_values|bottomk|topk|quantile)\\b(?=\\s*(?:\\(|by|without))",
    },
    { name: "support.function.promql", match: "\\b[a-z_]+(?=\\s*\\()" },
    {
      begin: "\\{",
      end: "\\}",
      name: "meta.label-matchers.promql",
      patterns: [
        { name: "string.quoted.double.promql", match: '"(?:[^"\\\\]|\\\\.)*"' },
        { name: "keyword.operator.promql", match: "=~|!~|!=|=" },
        {
          name: "entity.other.attribute-name.promql",
          match: "[a-zA-Z_][a-zA-Z0-9_]*",
        },
      ],
    },
    { name: "keyword.operator.promql", match: "[-+*/%^]|==|!=|<=|>=|<|>" },
    {
      name: "variable.other.metric.promql",
      match: "\\b[a-zA-Z_:][a-zA-Z0-9_:]*\\b",
    },
  ],
};
