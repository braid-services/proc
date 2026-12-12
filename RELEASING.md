# Releasing

One module, `braid.services/proc`, released by a tag on main and its notes
in [CHANGES.md](CHANGES.md). No script: each step below is one command or
one check.

Before 1.0, a release that breaks the API or the wire is a minor one
(v0.N.0), and its notes say how to move; one that breaks neither is a
patch (v0.N.M).

## Before the tag

1. **The notes.** CHANGES.md's section for the release, its heading the
   version and the date, says what broke and how to move, what was added,
   and what was fixed. A change to the wire bumps `protoVersion` (I27), and
   the notes say whether nodes of the last release and this one can share a
   cluster. Pushed to main first, so that the checks below run on the
   commit to tag.
2. **The campaign**, when links, sessions or locking changed since the last
   one ran clean: `gh workflow run campaign.yml --ref main -f fuzztime=4h`.
   A failing input is kept as the run's artifact: it goes under
   `testdata/fuzz` with its fix, and the campaign runs again.
3. **The slow checks** pass on the commit to tag, as CI does: the model's
   full TLC run (`gh workflow run model.yml --ref main`) and both mutation
   passes (`gh workflow run mutation.yml --ref main`), with no survivor
   unexplained.
4. **The import path is served.** From a clean module outside the
   repository, `GOPROXY=direct go list -m braid.services/proc@main`
   resolves, and `curl -fsS 'https://braid.services/proc/proctest?go-get=1'`
   answers with `<meta name="go-import" content="braid.services/proc git
   https://github.com/braid-services/proc">`. A tag the proxy cannot fetch
   is one nobody can use.

## The tag

The commit tagged is the one the checks ran on, which each run's page
names; it is main's head, or a change landed meanwhile and the checks it
touches run again.

```sh
git fetch origin
git tag -a vX.Y.Z -m vX.Y.Z <commit>
git push origin vX.Y.Z
```

Never tag a version not meant to exist: the module proxy keeps every
version it has fetched, and deleting or moving the tag changes nothing
there. A release that was a mistake is retracted by the next one, with a
`retract` directive in `go.mod`.

## After the tag

- The GitHub release, with the notes:
  `gh release create vX.Y.Z --verify-tag --title vX.Y.Z --notes-file notes.md`
  (`--verify-tag`, or a tag missing from origin is made from main), the
  file holding CHANGES.md's section with its links made absolute
  (`https://github.com/braid-services/proc/blob/vX.Y.Z/docs/DESIGN.md`): a
  release page resolves a relative one under `/releases`.
- The proxy fetches it, after which pkg.go.dev lists it:
  `GOPROXY=https://proxy.golang.org go list -m braid.services/proc@vX.Y.Z`.
- Each module of the organization that requires proc moves to the
  release with `go get braid.services/proc@vX.Y.Z`; from the
  organization's checkout, `find . -name go.mod -not -path
  '*/node_modules/*' -exec grep -l 'braid\.services/proc v' {} +` lists
  them, the site's docs module included. actor, groups, inspect, leader,
  moq and pubsub, whose protos import `PID`, also copy the release's
  `proto/braid/proc/v1/pid.proto` over their own
  `third_party/braid/proc/v1/pid.proto`.
- The site, braid-services/site, gives the release: `src/modules.ts`'s
  `release` for proc names the version, and its pages that say which
  version is out say so. Pushing its main publishes braid.services.
