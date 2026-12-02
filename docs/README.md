# Website

This website is built using [Docusaurus](https://docusaurus.io/), a modern static website generator.

## Installation

```bash
yarn
```

## Local Development

```bash
yarn start
```

This command starts a local development server and opens up a browser window. Most changes are reflected live without having to restart the server.

## Build

```bash
yarn build
```

This command generates static content into the `build` directory and can be served using any static contents hosting service.

## Deployment

Using SSH:

```bash
USE_SSH=true yarn deploy
```

Not using SSH:

```bash
GIT_USER=<Your GitHub username> yarn deploy
```

If you are using GitHub pages for hosting, this command is a convenient way to build the website and push to the `gh-pages` branch.

## Versions

The documentation has one version for the newest release of each minor version, and one for the newest commit. Release 0.2.1 takes the place of release 0.2.0.

| Version                                       | Source                             | Address            |
| --------------------------------------------- | ---------------------------------- | ------------------ |
| The newest release, which a reader gets first | `versioned_docs/version-<release>` | `/docs/`           |
| An older release                              | `versioned_docs/version-<release>` | `/docs/<release>/` |
| The newest commit, named like `0.2.0+abc1234` | `docs` and `sidebars.ts`           | `/docs/next/`      |

The releases are [the versions of Docusaurus](https://docusaurus.io/docs/versioning). `yarn docusaurus docs:version <release>` makes one from the documentation as it is then:

- `versioned_docs/version-<release>` is a copy of the `docs` folder.
- `versioned_sidebars/version-<release>-sidebars.json` is the sidebar that `sidebars.ts` gives.
- `versions.json` lists the releases, the newest first. A reader gets the first one first.

The name of the newest commit's version is the version in `Cargo.toml` and the commit the site is built from, in the format of `raio::VERSION`. A build with uncommitted changes ends in `.dirty`.

The notice at the top of a page of a version that is not the newest release has its wording in `i18n/en/code.json`, where Docusaurus reads replacements for the text of its theme.

### The version of a release

The release workflow runs `docusaurus docs:version` and adds the result to the pull request of the release. It does so again at each commit to `main` until the release, so the release has the documentation of the newest commit. It also
removes the other releases of the same minor version. A release needs no other step.

To add the version of a release by hand:

```bash
yarn docusaurus docs:version 0.3.0
```

To remove a version, such as an earlier release of the same minor version, delete its folder in `versioned_docs`, its file in `versioned_sidebars` and its line in `versions.json`.

### Change the documentation

- `docs/quick-start.md` is the page at `/docs/next/quick-start`.
- `versioned_docs/version-0.2.0/quick-start.md` is the page of release 0.2.0. Change it only to correct what the documentation of that release says.
- An image is next to the page that shows it, in an `img` folder. `docusaurus docs:version` copies the `docs` folder, so every release keeps its own images. The build stops when a page shows an image from outside the `docs` folder.
