import {existsSync, statSync} from 'node:fs';
import path from 'node:path';

import type * as Preset from '@docusaurus/preset-classic';
import type {Config} from '@docusaurus/types';
import {themes as prismThemes} from 'prism-react-renderer';

const repository = 'https://github.com/MivernLabs/mivern-forge';
const root = path.resolve(__dirname, '..');

type MarkdownNode = {type: string; url?: string; children?: MarkdownNode[]};

// The guides link to source files, folders and examples that are not pages.
// Those links open on GitHub. A link to a missing file fails the build.
function repositoryUrl(sourceFile: string, url: string): string {
  const [target, fragment] = url.split('#', 2);
  const resolved = path.resolve(path.dirname(sourceFile), target);
  const relative = path.relative(root, resolved);
  if (relative.startsWith('..') || !existsSync(resolved)) {
    throw new Error(`Broken link in ${sourceFile}: ${url}`);
  }
  const kind = statSync(resolved).isDirectory() ? 'tree' : 'blob';
  const anchor = fragment === undefined ? '' : `#${fragment}`;
  return `${repository}/${kind}/main/${relative.split(path.sep).join('/')}${anchor}`;
}

// Docusaurus resolves links to Markdown pages. It copies other linked files
// into the site and treats extensionless links as routes, so this plugin sends
// every other relative link to GitHub first.
function isRepositoryFileLink(url: string): boolean {
  if (/^[a-z][a-z0-9+.-]*:/i.test(url) || url.startsWith('#') || url.startsWith('/')) {
    return false;
  }
  const extension = path.extname(url.split('#', 1)[0]);
  return extension !== '.md' && extension !== '.mdx';
}

function remarkRepositoryLinks() {
  return (tree: MarkdownNode, file: {path: string}): void => {
    const visit = (node: MarkdownNode): void => {
      if (node.type === 'link' && node.url !== undefined && isRepositoryFileLink(node.url)) {
        node.url = repositoryUrl(file.path, node.url);
      }
      node.children?.forEach(visit);
    };
    visit(tree);
  };
}

const config: Config = {
  title: 'Mivern Forge',
  tagline: 'Dataset and machine-learning workflows with verified, reusable artifacts',

  future: {
    v4: true,
  },

  // The site is built and served locally. The repository is private.
  url: 'http://localhost',
  baseUrl: '/',

  onBrokenLinks: 'throw',
  onBrokenAnchors: 'throw',

  markdown: {
    format: 'detect',
    hooks: {
      onBrokenMarkdownLinks: 'throw',
      onBrokenMarkdownImages: 'throw',
    },
  },

  i18n: {
    defaultLocale: 'en',
    locales: ['en'],
  },

  presets: [
    [
      'classic',
      {
        docs: {
          // Pages come from the package's own Markdown, so docs/ stays the only source.
          path: '..',
          include: [
            'README.md',
            'CONTRIBUTING.md',
            'docs/**/*.md',
            'examples/**/README.md',
          ],
          exclude: ['**/AGENTS.md', '**/CLAUDE.md', '**/node_modules/**'],
          routeBasePath: '/',
          sidebarPath: './sidebars.ts',
          editUrl: ({docPath}) => `${repository}/edit/main/${docPath}`,
          beforeDefaultRemarkPlugins: [remarkRepositoryLinks],
        },
        blog: false,
        theme: {
          customCss: './src/css/custom.css',
        },
      } satisfies Preset.Options,
    ],
  ],

  themeConfig: {
    colorMode: {
      respectPrefersColorScheme: true,
    },
    navbar: {
      title: 'Mivern Forge',
      items: [
        {
          href: repository,
          label: 'GitHub',
          position: 'right',
        },
      ],
    },
    prism: {
      theme: prismThemes.github,
      darkTheme: prismThemes.dracula,
      additionalLanguages: ['bash', 'yaml', 'json'],
    },
  } satisfies Preset.ThemeConfig,
};

export default config;
