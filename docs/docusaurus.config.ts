import { themes as prismThemes } from "prism-react-renderer";
import type { Config } from "@docusaurus/types";
import type * as Preset from "@docusaurus/preset-classic";
import remarkMath from "remark-math";
import rehypeKatex from "rehype-katex";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";

// This runs in Node.js - Don't use client-side code here (browser APIs, JSX...)

/**
 * The version of the documentation in the `docs` folder, which is newer than every release: the
 * version in Cargo.toml and the commit the site is built from, as `raio::VERSION` writes them.
 */
function unreleasedVersion(): string {
  const manifest = fs.readFileSync(path.join(__dirname, "../Cargo.toml"), "utf8");
  const version = /^version = "([^"]+)"/m.exec(manifest)?.[1];
  if (!version) throw new Error("Cargo.toml has no version");
  try {
    const describe = ["describe", "--always", "--exclude=*", "--abbrev=7", "--dirty=.dirty"];
    const commit = execFileSync("git", describe, { cwd: __dirname, encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] });
    return `${version}+${commit.trim()}`;
  } catch {
    return version; // The site is not built from a git checkout.
  }
}

/**
 * The releases that have documentation, the newest first. A release has a copy of the
 * documentation in `versions/<release>`: the `docs` folder and `sidebars.ts` as they were at the
 * release. Only the newest release of each minor version is one of them: with 0.2.0 and 0.2.1,
 * the site has 0.2.1.
 */
const releasesFolder = path.join(__dirname, "versions");
const minorVersion = (release: string) => release.split(".").slice(0, 2).join(".");
const releases = (fs.existsSync(releasesFolder) ? fs.readdirSync(releasesFolder, { withFileTypes: true }) : [])
  .filter((entry) => entry.isDirectory())
  .map((entry) => entry.name)
  .sort((a, b) => b.localeCompare(a, undefined, { numeric: true }))
  .filter((release, index, all) => index === all.findIndex((other) => minorVersion(other) === minorVersion(release)));

/**
 * Makes Docusaurus read the releases from the `versions` folder. It looks for them in
 * `versioned_docs`, `versioned_sidebars` and `versions.json` and has no option for another place,
 * so this replaces the two functions of its documentation plugin that say where the versions are.
 *
 * The two functions are not part of what Docusaurus promises to keep. If an upgrade changes them,
 * the build stops with an error: here, or because `lastVersion` below names a release that
 * Docusaurus did not find.
 */
function readReleasesFromTheVersionsFolder(): void {
  // eslint-disable-next-line @typescript-eslint/no-require-imports
  const files = require("@docusaurus/plugin-content-docs/lib/versions/files.js");
  const { readVersionNames, getVersionMetadataPaths } = files;
  if (typeof readVersionNames !== "function" || typeof getVersionMetadataPaths !== "function") {
    throw new Error("Docusaurus changed the functions that docusaurus.config.ts replaces to read the versions folder.");
  }
  // The documentation is the plugin with the id "default", and "current" is its `docs` folder.
  files.readVersionNames = async (siteDir: string, options: { id: string }) => {
    return options.id === "default" ? ["current", ...releases] : readVersionNames(siteDir, options);
  };
  files.getVersionMetadataPaths = async (version: { versionName: string; options: { id: string } }) => {
    if (version.options.id !== "default" || version.versionName === "current") return getVersionMetadataPaths(version);
    const release = path.join(releasesFolder, version.versionName);
    return { contentPath: path.join(release, "docs"), contentPathLocalized: undefined, sidebarFilePath: path.join(release, "sidebars.ts") };
  };
}

readReleasesFromTheVersionsFolder();

const config: Config = {
  stylesheets: [
    {
      href: "https://cdn.jsdelivr.net/npm/katex@0.13.24/dist/katex.min.css",
      type: "text/css",
      integrity: "sha384-odtC+0UGzzFL/6PNoE8rX/SPcQDXBJ+uRepguP4QkPCm2LBxH3FA3y+fKSiJ+AmM",
      crossorigin: "anonymous",
    },
  ],
  headTags: [
    {
      // Applies the reader's language before the page is drawn; see src/components/Language.
      tagName: "script",
      attributes: {},
      innerHTML: `(function () {
  var linked = new URLSearchParams(window.location.search).get("lang");
  if (linked === "python" || linked === "rust") window.localStorage.setItem("raio.language", linked);
  var stored = window.localStorage.getItem("raio.language");
  document.documentElement.dataset.language = stored === "rust" ? "rust" : "python";
})();`,
    },
  ],
  title: "Raio",
  tagline: "A deterministic realtime async runtime",
  favicon: "img/favicon.png",

  // Future flags, see https://docusaurus.io/docs/api/docusaurus-config#future
  future: {
    v4: true, // Improve compatibility with the upcoming Docusaurus v4
  },

  // Set the production url of your site here
  url: "https://raio-robotics.com",
  // Set the /<baseUrl>/ pathname under which your site is served
  // For GitHub pages deployment, it is often '/<projectName>/'
  baseUrl: "/",

  // GitHub pages deployment config.
  // If you aren't using GitHub pages, you don't need these.
  organizationName: "raio-robotics", // Usually your GitHub org/user name.
  projectName: "raio", // Usually your repo name.

  onBrokenLinks: "throw",

  // Even if you don't use internationalization, you can use this field to set
  // useful metadata like html lang. For example, if your site is Chinese, you
  // may want to replace "en" with "zh-Hans".
  i18n: {
    defaultLocale: "en",
    locales: ["en"],
  },

  presets: [
    [
      "classic",
      {
        docs: {
          remarkPlugins: [remarkMath],
          rehypePlugins: [rehypeKatex],
          sidebarPath: "./sidebars.ts",
          // The newest release is the version a reader gets first. The `docs` folder is the
          // version after the releases, at /docs/next.
          lastVersion: releases[0],
          versions: {
            current: { label: unreleasedVersion() },
          },
          // editUrl: "https://github.com/facebook/docusaurus/tree/main/packages/create-docusaurus/templates/shared/",
        },
        blog: {
          showReadingTime: true,
          feedOptions: {
            type: ["rss", "atom"],
            xslt: true,
          },
          // editUrl: "https://github.com/facebook/docusaurus/tree/main/packages/create-docusaurus/templates/shared/",
          // Useful options to enforce blogging best practices
          onInlineTags: "warn",
          onInlineAuthors: "warn",
          onUntruncatedBlogPosts: "warn",
        },
        theme: {
          customCss: "./src/css/custom.css",
        },
      } satisfies Preset.Options,
    ],
  ],

  plugins: [
    [
      // The pages of the applications built with Raio, apart from the documentation.
      "@docusaurus/plugin-content-docs",
      {
        id: "examples",
        path: "examples",
        routeBasePath: "examples",
        sidebarPath: "./sidebarsExamples.ts",
      },
    ],
  ],

  themeConfig: {
    colorMode: {
      respectPrefersColorScheme: true,
    },
    navbar: {
      logo: {
        alt: "Raio",
        src: "img/raio-lockup-black-rounded.svg",
        srcDark: "img/raio-lockup-white-rounded.svg",
      },
      items: [
        {
          type: "docSidebar",
          sidebarId: "docsSidebar",
          position: "left",
          label: "Documentation",
        },
        {
          type: "docSidebar",
          sidebarId: "examplesSidebar",
          docsPluginId: "examples",
          position: "left",
          label: "Examples",
        },
        { to: "/blog", label: "Blog", position: "left" },
        {
          type: "docsVersionDropdown",
          position: "right",
          dropdownActiveClassDisabled: true,
        },
        {
          // The GitHub logo, drawn by `.header-github-link` in src/css/custom.css.
          href: "https://github.com/raio-robotics/raio",
          position: "right",
          className: "header-github-link",
          "aria-label": "GitHub repository",
        },
      ],
    },
    footer: {
      style: "dark",
      links: [
        {
          title: "Index",
          items: [
            {
              label: "Documentation",
              to: "/docs/quick-start",
            },
            {
              label: "Blog",
              to: "/blog",
            },
          ],
        },
        {
          title: "Community",
          items: [
            {
              label: "GitHub Issues",
              href: "https://github.com/raio-robotics/raio/issues",
            },
            {
              label: "Slack",
              href: "https://join.slack.com/t/raio-hq/shared_invite/zt-4h90ce5q9-adb~cElnfDwekfEjcY0BtA",
            },
          ],
        },
        {
          title: "More",
          items: [
            {
              label: "GitHub",
              href: "https://github.com/raio-robotics/raio",
            },
          ],
        },
      ],
      copyright: `Copyright © ${new Date().getFullYear()} Raio Robotics. Built with Docusaurus.`,
    },
    prism: {
      theme: prismThemes.github,
      darkTheme: prismThemes.dracula,
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
