# Docker image

The `Dockerfile` at the repository root builds the `krusta` binary with Krusta Studio built
in, on a distroless base image (glibc only, no shell), running as an unprivileged user. It
is about 40 MB. CI builds it for `linux/amd64` and `linux/arm64` on every pull request that
touches it (`.github/workflows/docker.yml`), and a `vX.Y.Z` tag pushes it to
`ghcr.io/krusta-ai/krusta:X.Y.Z`. The package is public, so `docker pull` needs no login.
(Maintainers: GitHub creates a new package as private; after the first release, set its
visibility to public once in the package settings.)

Today the image runs `krusta studio`: the Studio UI, served on its own, for one or more
Krusta servers. When the Observe server (`krusta observe`) lands, it becomes the image's
default command; the Studio command stays available.

## Build and run

```sh
docker build -t krusta .
docker run --rm -p 4200:4200 krusta --server https://agents.example.com
```

The entrypoint is `krusta studio --addr 0.0.0.0:4200`; arguments after the image name are
added to it: `--server` (repeatable; the first is the default), `--base-path`,
`--api-prefix`, `--asset-url`. The address is fixed by the entrypoint (map another host port
with `-p` instead), and `--open` has no browser to open in a container. `docker stop` sends `SIGTERM`,
which stops the server cleanly.

Open `http://localhost:4200/`. Each server must allow the Studio's origin in its CORS
settings, for example in Rust:

```rust,ignore
let server = krusta::server::Server::builder()
    .cors(krusta::server::CorsConfig::default().allow_origin("http://localhost:4200")?)
    // ...
    .build()?;
```

If no server answers, Studio shows a connect form that names the URL it tried.

## Multi-arch

The UI and the binary are built on the build machine's platform; the binary is
cross-compiled for the target, so no emulation is needed:

```sh
docker buildx build --platform linux/amd64,linux/arm64 -t krusta .
```
