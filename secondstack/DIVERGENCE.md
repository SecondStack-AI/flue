# SecondStack Flue fork

Maintainer: Dmitriy Alergant for SecondStack-AI.
Upstream base: `withastro/flue` 2.3.0, `deee93b40d275ecc9a50c50af2158f20089d54bc`.
The Apache-2.0 license and upstream history are retained.

| Change                                                            | Validation                                                                                   | Return upstream when                                                                   |
| ----------------------------------------------------------------- | -------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------- |
| Persist exact tool declarations and their entry positions (#882)  | Runtime replay and checkpoint tests; SecondStack native tool-cache acceptance                | Upstream reads the persisted declarations without rewriting their historical positions |
| Accurate workspace attach/detach/replacement signals (#883)       | Runtime workspace transition tests                                                           | Upstream carries equivalent transition messages                                        |
| Optional generated environment preamble (#884)                    | Runtime prompt tests; SecondStack instruction inventory                                      | Upstream provides a supported opt-out                                                  |
| Compaction with unchanged recent groups and manual entry (#887)   | Runtime compaction tests; SecondStack provider, billing and command acceptance               | Upstream supports the same persistent compaction contract                              |
| Exact dependency pins and organization packages                   | Registry publication-date audit; CI package build and clean consumer install                 | Upstream release replaces the fork without a dependency or persistence incompatibility |
| Bounded submission updates and scoped settlement observation      | Runtime projection/recovery tests; installed-package and real PostgreSQL consumer acceptance | Upstream provides equivalent bounded reads with durable identity and cursor semantics  |
| 250 ms queued canonical delta flush                               | Runtime writer tests; consumer delayed-finish streaming and database-cost measurements       | Upstream provides equivalent bounded mid-block streaming latency                       |
| Pi 1.5.0: TypeBox imported directly, Workers AI tool-support mode | Runtime typecheck and tests; SecondStack Agent Platform unit and integration suites          | Upstream supports Pi 1.5 or later                                                      |
| Externally fenced Node startup lease recovery                     | Runtime restart tests cover unexpired leases, default expiry and stale writes                | Upstream supports startup takeover under exclusive external ownership                  |
| Serialized settlement append (withastro/flue#958)                 | Runtime test races two finalizers on one writer; PostgreSQL adapter suite                    | Upstream settles an already durable canonical record idempotently under concurrency    |
| Bounded Node conversation fold residency (withastro/flue#822)     | Runtime regression covers eviction, active turns and rehydration                             | Upstream bounds reduced state independently of producer ownership                      |
| Data writes while the first step streams (withastro/flue#992)     | Runtime tests cover live delivery, reconnect, cancellation, retry, crash and old records     | Move to Flue 3, which shows a waiting model call in its own way                        |
| Interrupted answers: `failure` on `message-completed`, text kept  | Runtime tests drive failed, retried and stopped model calls and the turn after them          | Upstream reports failed steps to streams and keeps their text in later context         |

Upstream closed withastro/flue#992 as intended behavior: Flue 3 refuses every data write made during a model call.
Drop this change when moving to Flue 3, and show a waiting call through Pi's live generation state instead (`generation.deferred` or `generation.retry` in the `pi.live` document).
The interrupted answers change is not filed upstream, because Flue 2 is no longer developed there.

SecondStack Agent Platform owns the external shard fence for `start({ reclaimLeasesOnStartup: true })` and must hold exclusive runtime ownership of the persistence scope before enabling it.

## Release contract

A `secondstack-v2.3.0-secondstack.N` tag builds and validates runtime and PostgreSQL adapter packages in Actions.
Only Actions creates the tag's GitHub release and attaches the `@secondstack-ai/flue-runtime` and `@secondstack-ai/flue-postgres` tarballs to it.
There is no registry publication: consumers depend on the release asset URLs, and their lockfile records each tarball's integrity, so no credential is needed to install.
Package tarballs contain their source commit, upstream commit and Actions run id in `provenance.json`; Actions retains npm integrity output with the tarballs.
Package source names remain upstream-compatible; packaging stages the organization names without changing imports.
The adapter depends on the runtime tarball of the same release under the `@flue/runtime` alias, and SecondStack uses that same alias and URL.
This permits one runtime implementation for public, internal and adapter imports.

`2.3.0-secondstack.11` and earlier were published to GitHub Packages; `2.3.0-secondstack.12` is the first release-asset version and has the same runtime code as `.11`.

`2.3.0-secondstack.11` includes the native submission-stream implementation and preserves resume cursors when concurrent writes overtake a page's fold head.
Its API, checkpoint compatibility and validation are documented in [Submission streaming](./submission-streaming.md).
Consumers must use the published packages without modifying compiled bundles.

## Persistence and rollback

Pause new admissions and finish active work before replacing shard owners.
The fork reads version-1 and version-2 records, writes version-2 records, and preserves old streams through a current-tool baseline.
Upstream version-1 readers reject newly written streams.
Fork releases up to `2.3.0-secondstack.16` reject a stream that holds a data write from before the first completed step, so do not return to them once a later release has run.
Missing historical declarations cannot be reconstructed.
Returning to upstream requires a compatible reader or a separately reviewed offline conversion with a backup and tested restore.
An old image alone is not a rollback plan.

Existing summary text is rendered as plain text instead of XML-escaped text, causing a one-time prefix change for old compacted streams.
The fit contract requires positive model context and output limits; unknown limits fail rather than use upstream fallback estimates.
Retained user and tool-result images each use a fixed 500-token compaction estimate, independent of provider and image encoding.
Direct instance dispatch during compaction returns `SessionBusyError`; callers that schedule non-Chat work must retry this busy result.
