# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| 1.x | yes |
| below 1.0 | no |

A fix, including a security fix, ships in a new 1.x release. The [Compatibility Policy](https://jaehyeon.me/desflow/latest/about/compatibility/) says which Python versions and platforms 1.x supports.

## What Is Not a Vulnerability

A model can hold Python code, and `desflow run` and the server run it with the rights of the user that started them. Anyone who can upload a model to the server can therefore run code on its machine, and read what the server's user can read, among it the key of the secrets when it is kept in a file. [Access from Other Machines](https://jaehyeon.me/desflow/latest/server/team-access-and-workers/#access-from-other-machines) and [Secrets and Passwords](https://jaehyeon.me/desflow/latest/server/secrets/) say whom to give the login.

These are vulnerabilities: a request with no login that reads or changes something, a secret that a simulation gets without being named for it, the unchanged value of a secret in a run's log, on a page or in an answer of the API, and an MCP tool that lets an agent pass the limits of its `pattern` block or see the fault it is asked to find.

## Report a Vulnerability

Report a vulnerability privately, not in a public issue. On the [Security tab](https://github.com/jaehyeon-kim/desflow/security) of jaehyeon-kim/desflow, choose **Report a vulnerability**, which opens a private report that only the maintainer can read. Give the desflow version, what an attacker can do, and the steps or a model that shows it.

When the vulnerability is confirmed, the fix ships in a new 1.x release, and a GitHub security advisory describes it.
