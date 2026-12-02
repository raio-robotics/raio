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

| Version                                       | Source                   | Address            |
| --------------------------------------------- | ------------------------ | ------------------ |
| The newest release, which a reader gets first | `versions/<release>`     | `/docs/`           |
| An older release                              | `versions/<release>`     | `/docs/<release>/` |
| The newest commit, named like `0.2.0+abc1234` | `docs` and `sidebars.ts` | `/docs/next/`      |

`versions/<release>` holds the documentation of a release as it was at the release:

- `versions/<release>/docs` is a copy of the `docs` folder.
- `versions/<release>/sidebars.ts` is a copy of `sidebars.ts`.

The name of the newest commit's version is the version in `Cargo.toml` and the commit the site is built from, in the format of `raio::VERSION`. A build with uncommitted changes ends in `.dirty`.

`docusaurus.config.ts` makes Docusaurus read the releases from the `versions` folder. The site has no `versioned_docs`, `versioned_sidebars` or `versions.json`, and `docusaurus docs:version`, which writes those, is not used.

The notice at the top of a page of a version that is not the newest release has its wording in `i18n/en/code.json`, where Docusaurus reads replacements for the text of its theme.

### The version of a release

The release workflow adds `versions/<release>` to the pull request of the release, and renews it at each commit to `main` until the release. It also removes the folders of the other releases of the same minor version. A release needs no
other step.

To add the version of a release by hand:

```bash
mkdir versions/0.3.0
cp -r docs versions/0.3.0/docs
cp sidebars.ts versions/0.3.0/sidebars.ts
```

Remove the folder of an earlier release of the same minor version. The site leaves it out in any case.

### Change the documentation

- `docs/quick-start.md` is the page at `/docs/next/quick-start`.
- `versions/0.2.0/docs/quick-start.md` is the page of release 0.2.0. Change it only to correct what the documentation of that release says.
