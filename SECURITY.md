# Security Policy

## Supported Versions

Warren is pre-1.0: only the **latest release** receives security fixes.

## Reporting a Vulnerability

Please do **not** open a public issue for security vulnerabilities.

Report them through either channel:

- GitHub private vulnerability reporting: <https://github.com/Gradient-DS/warren/security/advisories/new>
- Email: **lex@gradient-ds.com**

Please include a description of the issue, steps to reproduce, the affected version(s), and any known impact.

You can expect an acknowledgement within 5 business days. We ask that you give us a reasonable window to investigate and ship a fix before any public disclosure.

## Security review guidelines

- Read the threat model first: [warren/docs/threat-model.md](warren/docs/threat-model.md). It lists the trust
  boundaries, the controls with their files, the known gaps, and what the deploying application must do.
- P0: a change that lets a document location read outside `documents.path_base_dir`, registers the `path`
  resolver without a base directory, or makes message content reach pickle, `eval`, `yaml.load` or a dynamic
  import. These break controls the code documents, and they turn a message into file disclosure or code execution.
- P1: a change that widens what a location can reach (a new scheme, a resolver without limits, redirects to
  arbitrary hosts by a new path), message fields passed unchecked into MongoDB filters or Redis keys, a retry or
  redelivery path without a cap, or credentials that can reach logs. A change that weakens the `url` resolver's redirect
  limit, size cap (including on decompression and redirect bodies) or URL redaction is P1. Credentials sent to
  another origin on a redirect are P0. Which hosts a URL may name is the deployer's choice, not a finding.
- P1: docs or code that present scopes as an authorisation boundary. They are a storage namespace.
- Do not flag the documented trust decisions as vulnerabilities: unauthenticated broker messages, the
  unauthenticated health endpoint, handlers and pipeline specs running with the process's credentials, and
  `runtime_scripts` importing the modules a spec names.
- Do not flag the known gaps in the threat model again unless the change makes them worse.
