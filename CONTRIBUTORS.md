# Contributors

Thank you to everyone who has helped build vintagelog.

This list comes from the repository's public history and is refreshed before each release.
Code is only one way to contribute: bug reports, reviews, tests, documentation and helpful
discussion all count. [GOVERNANCE.md](GOVERNANCE.md#recognition) explains how contributions are
recognized. People appear in the order of their first contribution. If you would like to be left out
or listed differently, open an issue or say so in a pull request.

Maintainer: [@javadzareei](https://github.com/javadzareei)

## Pull requests

- [@suirindo](https://github.com/suirindo)
  - [#12](https://github.com/javadzareei/vintagelog/pull/12) Add a CLI command to inspect revision history
  - [#11](https://github.com/javadzareei/vintagelog/pull/11) Name regression test modules by behavior
  - [#42](https://github.com/javadzareei/vintagelog/pull/42) docs: list reprojob, coordledger and review-ledger in Related tools
- [@archithaprasad](https://github.com/archithaprasad)
  - [#13](https://github.com/javadzareei/vintagelog/pull/13) docs: add recipe for reading point-in-time CSV in pandas
- [@LetMeSleep8h](https://github.com/LetMeSleep8h)
  - [#31](https://github.com/javadzareei/vintagelog/pull/31) Keep microsecond precision when locating UTC offset changes
  - [#32](https://github.com/javadzareei/vintagelog/pull/32) Return CLI data errors for invalid asof and check inputs
- [@bytevion-com](https://github.com/bytevion-com)
  - [#33](https://github.com/javadzareei/vintagelog/pull/33) Name the source file and missing field in quality report errors
- [@victorhobdev](https://github.com/victorhobdev)
  - [#35](https://github.com/javadzareei/vintagelog/pull/35) Document and test the retry boundary for oversized HTTP 200 responses
  - [#53](https://github.com/javadzareei/vintagelog/pull/53) fix(worker): keep smaller sources deliverable in oversized runs
  - [#59](https://github.com/javadzareei/vintagelog/pull/59) Speed up daily queries by sweeping receipt eligibility times
  - [#60](https://github.com/javadzareei/vintagelog/pull/60) Read run history once per Worker pull
  - [#62](https://github.com/javadzareei/vintagelog/pull/62) Add optional pandas joins for point-in-time series
  - [#61](https://github.com/javadzareei/vintagelog/pull/61) Allow one-off Worker backfills with --worker-after
  - [#76](https://github.com/javadzareei/vintagelog/pull/76) Exercise point-in-time cutoffs with out-of-order availability
- [@AndresBarriosProgramacion26](https://github.com/AndresBarriosProgramacion26)
  - [#39](https://github.com/javadzareei/vintagelog/pull/39) test: compare point-in-time queries with a seeded reference
  - [#68](https://github.com/javadzareei/vintagelog/pull/68) test: cover JSON records parser options
- [@mahdi-taghi](https://github.com/mahdi-taghi)
  - [#41](https://github.com/javadzareei/vintagelog/pull/41) Update the standalone install examples to vintagelog 0.1.2
  - [#70](https://github.com/javadzareei/vintagelog/pull/70) test: cover invalid Source definitions one field at a time
- [@atom2558](https://github.com/atom2558)
  - [#19](https://github.com/javadzareei/vintagelog/pull/19) Fix Worker 304 and missing response diagnostics
  - [#52](https://github.com/javadzareei/vintagelog/pull/52) Pin the PyPI publish action to v1.14.3
- [@Kadafimuamar](https://github.com/Kadafimuamar)
  - [#40](https://github.com/javadzareei/vintagelog/pull/40) fix(http): refuse private hosts and redirects in direct collection
- [@Vedantaware15](https://github.com/Vedantaware15)
  - [#57](https://github.com/javadzareei/vintagelog/pull/57) Report out-of-range UTC conversions without a traceback
  - [#84](https://github.com/javadzareei/vintagelog/pull/84) Add an optional offline Worker deployment smoke test
  - [#101](https://github.com/javadzareei/vintagelog/pull/101) Document Worker pull limits and clarify pagination error
  - [#103](https://github.com/javadzareei/vintagelog/pull/103) Preserve validated Worker runs when a pull reaches the response cap
- [@Apeksha9389](https://github.com/Apeksha9389)
  - [#18](https://github.com/javadzareei/vintagelog/pull/18) Reject unordered parser output
- [@mdabydeen](https://github.com/mdabydeen)
  - [#91](https://github.com/javadzareei/vintagelog/pull/91) Fail collect --allow-partial when the Worker pull failed
  - [#98](https://github.com/javadzareei/vintagelog/pull/98) Reject non-table parser\_options with a config error
- [@RiyanshJaiswal](https://github.com/RiyanshJaiswal)
  - [#38](https://github.com/javadzareei/vintagelog/pull/38) Require explicit evidence for assumed backfill timing
- [@arin30](https://github.com/arin30)
  - [#58](https://github.com/javadzareei/vintagelog/pull/58) fix: reject duplicate series IDs within a source
- [@gravion-ux](https://github.com/gravion-ux)
  - [#105](https://github.com/javadzareei/vintagelog/pull/105) test: pin quality-report and time-helper rules
