# R6 Chronos DB

The comparison card names Chronos DB 0.9.5 from 2090-labs, K01 and K02 only.
The [upstream release list](https://github.com/2090-labs/Chronos-DB/releases)
available during preparation listed 0.9.3 as its latest visible release;
the [requested tag](https://github.com/2090-labs/Chronos-DB/releases/tag/v0.9.5)
could not be verified. Do not substitute another Chronos project or an
unapproved version. The public [upstream documentation](https://github.com/2090-labs/Chronos-DB)
describes a distinct engine with a PostgreSQL wire interface and its own
world/branch operations. Exact syntax and compatibility must be confirmed
against the requested release.

When the lead has verified and approved the exact package and license,
prepare an isolated local fixture for each of K01 and K02. Use the
source fixture row rule and record its checksum and engine build. Create
a fresh world/branch, execute the unmodified K script where supported,
inspect its native report and verify the parent is unchanged. The restored
key case requires actual write evidence for a touched-key verdict; an
absent or incomplete history remains unverified. Do not attempt merge or
write-back into another database. Preserve SQL incompatibilities separately
from a wrong verdict. Measure setup time and record observed verdicts only.

The requested version was not fetched or installed, no engine was started,
and both cases remain not run. Do not record results from documentation.
