# thunder-sandbox

This repository is public: the Python SDK for Thunder Compute sandboxes.

## Public repository: reference only external things

Everything here (code, comments, docstrings, tests, docs, commit messages, pull request titles and bodies, review replies) must make sense to someone outside Thunder Compute and must not reveal anything internal.

- Never link to or name Thunder Compute's private repositories, or their pull requests, issues, commits, branches or files.
- Never name internal services, components, tools or infrastructure: describe what the user sees ("the sandbox", "Thunder's API", "the gateway the SDK connects to"), not how Thunder builds it.
- Never mention internal test harnesses, scripts, dashboards, tickets, Slack, cluster or node names, organization or sandbox IDs, or anything that isn't publicly documented.
- Behaviour of the service the SDK depends on is stated as a fact about the sandbox or the API, not as a reference to where it is implemented.
- The proto in `proto/` is the public contract; its comments follow the same rule.
