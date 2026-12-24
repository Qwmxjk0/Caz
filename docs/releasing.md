# Making a release

1. Set the new `version` in `Cargo.toml`, run `cargo build` so that `Cargo.lock` follows,
   put the version into `deploy/kubernetes.yaml` too, and commit all three.
2. Tag that commit and push the tag:

   ```bash
   git tag v0.1.0
   ```

   ```bash
   git push origin main v0.1.0
   ```

[`release.yml`](../.github/workflows/release.yml) then runs every check, builds the image
for Intel/AMD and for ARM, tests both, and publishes them as one image under
`ghcr.io/<owner>/caz`, tagged with the version and `latest`. A version with a dash, like
`0.2.0-beta1`, does not become `latest`. Nothing is published when a check fails or when
the tag and `Cargo.toml` disagree.

## The first time only

- GitHub makes a new package private. Open it from the Packages list of your profile,
  then *Package settings*, *Change visibility*, *Public*. This cannot be undone.
- Check that anyone can fetch it: `docker logout ghcr.io`, then
  `docker pull ghcr.io/<owner>/caz`.
