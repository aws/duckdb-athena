## Reporting Security Issues

Amazon Web Services (AWS) practices industry-standard Coodinated Vulnerability Disclosure (CVD) with the goal of reducing adversary advantage while a security vulnerability is being addressed. The [CERT® Guide to Coordinated Vulnerability Disclosure](https://certcc.github.io/CERT-Guide-to-CVD/tutorials/cvd_in_a_nutshell/) provides information about the CVD process, and outlines tools and practices that can help achieve this goal.
  
We kindly ask that you **do not** open a public GitHub issue to report security concerns.  
  
Instead, please submit the issue to the AWS Vulnerability Disclosure Program via [HackerOne](https://hackerone.com/aws_vdp) or send your report via [email](mailto:aws-security@amazon.com).  
  
For more details, visit the [AWS Vulnerability Reporting Page](http://aws.amazon.com/security/vulnerability-reporting/).  

Thank you in advance for collaborating with us to help protect our customers.

## Dependency security maintenance

The AWS Athena client maintainers own security advisory checks for the dependencies
in the Athena DuckDB extension. Automated scan coverage is evaluated against the
component inventory for every supported release. An unmapped component or missing
SBOM is a coverage gap, not evidence that the release has no vulnerabilities.

The maintainers review uncovered components at least weekly and before each
release. This includes nanoarrow and its bundled flatcc, and any other components
whose version or advisory mapping is absent from the scan. Check upstream security
advisories, release notes, and security fixes for the exact shipped versions and
local patches. A clean automated scan does not replace these checks.

For each review, record the date, reviewer, supported release and artifact
identities, component versions, sources checked, findings, and remediation links
in the maintenance tracker. Create the next review task with an owner and a due
date within seven days before completing the current task. A release review must
include any component or version changes since the last weekly check.

Triage potential vulnerabilities immediately with the security team, including
issues without a CVE identifier. Track each affected release and its patch or
accepted exception; an exception must have a rationale, owner, and expiry. Apply
security updates within the applicable patching deadlines and follow the
release process to rebuild, scan, sign, and publish the affected artifacts.
