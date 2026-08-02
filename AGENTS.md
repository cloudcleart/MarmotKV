# Repository Instructions

<!-- codebase-memory-mcp:start -->
# Codebase Knowledge Graph (codebase-memory-mcp)

This project uses codebase-memory-mcp to maintain a knowledge graph of the codebase.
ALWAYS prefer MCP graph tools over grep/glob/file-search for code discovery.

## Priority Order
1. `search_graph` — find functions, classes, routes, variables by pattern
2. `trace_path` — trace who calls a function or what it calls
3. `get_code_snippet` — read specific function/class source code
4. `query_graph` — run Cypher queries for complex patterns
5. `get_architecture` — high-level project summary

## When to fall back to grep/glob
- Searching for string literals, error messages, config values
- Searching non-code files (Dockerfiles, shell scripts, configs)
- When MCP tools return insufficient results

## Examples
- Find a handler: `search_graph(name_pattern=".*OrderHandler.*")`
- Who calls it: `trace_path(function_name="OrderHandler", direction="inbound")`
- Read source: `get_code_snippet(qualified_name="pkg/orders.OrderHandler")`
<!-- codebase-memory-mcp:end -->

## OpenWiki

This repository has documentation located in the /openwiki directory.

Start here:
- [OpenWiki quickstart](openwiki/quickstart.md)

OpenWiki includes repository overview, architecture notes, workflows, domain concepts, operations, integrations, testing guidance, and source maps.

When working in this repository, read the OpenWiki quickstart first, then follow its links to the relevant architecture, workflow, domain, operation, and testing notes.

## Code Knowledge Lookup

For questions about repository architecture, behavior, functions, call paths, data flow, storage formats, configuration, tests, or implementation details, use the `openwiki-code-reader` skill.

Follow this order:
1. Read `openwiki/quickstart.md` and search the relevant OpenWiki pages.
2. If OpenWiki fully answers the question, answer from it and link the canonical page.
3. If OpenWiki is missing or incomplete, use codebase-memory-mcp graph tools in the priority order defined above, then summarize the code evidence.
4. When graph discovery produces durable knowledge that was missing from OpenWiki, complete the plugin-enforced OpenWiki writeback before ending the turn.

Do not write temporary debugging state, speculation, secrets, or duplicate content into OpenWiki.
