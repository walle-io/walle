# Security policy

## Supported versions

walle is an early prerelease. Security fixes go into:

| Version | Supported |
| --- | --- |
| The newest `0.1.0-alpha.N` release | Yes |
| `edge` (`ghcr.io/walle-io/walle:edge`, built from every `main` push) | Yes |
| Older alpha releases | No: upgrade to the newest alpha |

## Reporting a vulnerability

Report vulnerabilities privately through GitHub's private vulnerability reporting: open the
repository's **Security** tab and choose **Report a vulnerability**. Please do not open a public
issue, discussion or pull request for a vulnerability.

A useful report says:

- the walle version (`walle --version`) or image digest;
- the roles and configuration involved, with secrets removed;
- the steps to reproduce, and what an attacker gains.

## What to expect

walle has a single maintainer, so responses are **best effort**: there is no
guaranteed response time. You will get an acknowledgement in the advisory thread when the report
has been read, and updates there as it is investigated and fixed.

## Disclosure policy

- Reports are handled in a private GitHub security advisory until a fix is released.
- The fix ships in a new alpha release and in `edge`. The advisory is then published, with a CVE
  requested through GitHub when the issue warrants one.
- Reporters are credited in the advisory unless they ask not to be.
- Please give the maintainer a reasonable time to release a fix before disclosing the issue
  publicly. If a report goes unanswered for a long time, say so in the advisory thread before
  disclosing.

The [security page](https://walle-io.github.io/walle/security/) of the documentation describes
what protects each listener and what walle redacts.
