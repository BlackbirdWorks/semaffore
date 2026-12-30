import { execSync } from 'node:child_process';
import path from 'node:path';
import { withMermaid } from 'vitepress-plugin-mermaid';

function resolveVersion(): string {
  const envVersion = process.env.SEMAFFORE_VERSION?.trim();
  if (envVersion) {
    return envVersion;
  }
  try {
    const tag = execSync("git describe --tags --exact-match --match 'v[0-9]*'", {
      stdio: ['ignore', 'pipe', 'ignore'],
    })
      .toString()
      .trim();
    if (tag) {
      return tag;
    }
  } catch {
    // HEAD is not an exact release tag; label as main
  }
  return 'main';
}

function rewriteHtmlMdLinks(content: string): string {
  return content.replace(/href="([^"#]+)\.md(#[^"]*)?"/g, (match, linkBase: string, anchor = '') => {
    if (linkBase.startsWith('http://') || linkBase.startsWith('https://')) {
      return match;
    }
    if (linkBase === 'README' || linkBase.endsWith('/README')) {
      const cleanBase = linkBase.slice(0, -'README'.length) || './';
      return `href="${cleanBase}${anchor}"`;
    }
    return `href="${linkBase}${anchor}"`;
  });
}

const version = resolveVersion();
const rawBase = process.env.DOCS_BASE?.trim() || '/';
const base = rawBase.endsWith('/') ? rawBase : `${rawBase}/`;

const blackbirdLogoSvg =
  '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 64 64">' +
  '<defs>' +
  '<linearGradient id="bb-nav-bg" x1="0" y1="0" x2="1" y2="1">' +
  '<stop offset="0%" stop-color="#0f172a"/>' +
  '<stop offset="100%" stop-color="#1e1b4b"/>' +
  '</linearGradient>' +
  '<linearGradient id="bb-nav-sr71" x1="0" y1="0" x2="0.4" y2="1">' +
  '<stop offset="0%" stop-color="#f8fafc"/>' +
  '<stop offset="55%" stop-color="#a5b4fc"/>' +
  '<stop offset="100%" stop-color="#22d3ee"/>' +
  '</linearGradient>' +
  '</defs>' +
  '<rect width="64" height="64" rx="14" fill="url(#bb-nav-bg)"/>' +
  '<g transform="translate(16.4 4.7) scale(0.13)">' +
  '<path fill="url(#bb-nav-sr71)" d="M 119 22 L 119 9 L 121 9 L 121 22 C 129 36 139 64 143.5 113 L 143.5 210 L 161 241 L 167 232 L 170.5 207 L 173 228 L 182 244 C 190 258 192.5 266 192.5 306 L 221 361 C 223 366 222 372 218 375 L 189 384 L 184 378 L 179 378 L 178 382 L 170 378 L 169 382 L 162 377 L 156 389 L 136 396 L 123.5 399 L 120 410 L 116.5 399 L 104 396 L 84 389 L 78 377 L 71 382 L 70 378 L 62 382 L 61 378 L 56 378 L 51 384 L 22 375 C 18 372 17 366 19 361 L 47.5 306 C 47.5 266 50 258 58 244 L 67 228 L 69.5 207 L 73 232 L 79 241 L 96.5 210 L 96.5 113 C 101 64 111 36 119 22 Z"/>' +
  '</g></svg>';

export default withMermaid({
  base,
  title: 'Semaffore',
  description: 'Fast, self-hosted Rust feature flag relay with OpenFeature OFREP, S3 flag sets, and Valkey segments',
  appearance: 'dark',
  cleanUrls: true,
  lastUpdated: true,
  srcDir: 'userguide',
  srcExclude: ['**/node_modules/**'],
  ignoreDeadLinks: [/^https?:\/\/localhost/],

  mermaid: {
    theme: 'base',
    flowchart: {
      htmlLabels: false,
      nodeSpacing: 44,
      rankSpacing: 48,
      padding: 20,
      useMaxWidth: false,
    },
    themeVariables: {
      fontFamily: 'ui-sans-serif, system-ui, -apple-system, sans-serif',
      fontSize: '14px',
      primaryColor: '#251c17',
      primaryTextColor: '#f4ebe4',
      primaryBorderColor: '#d98254',
      lineColor: '#f07b42',
      secondaryColor: '#1b1512',
      tertiaryColor: '#2a1e18',
      edgeLabelBackground: '#1b1512',
      clusterBkg: '#1b1512',
      clusterBorder: '#5a4236',
    },
  },

  markdown: {
    theme: 'github-dark',
    config(md) {
      const defaultCodeInline = md.renderer.rules.code_inline;
      md.renderer.rules.code_inline = (tokens, idx, options, env, self) => {
        const token = tokens[idx];
        if (token.content.includes('{{') || token.content.includes('}}')) {
          token.attrSet('v-pre', '');
        }
        return defaultCodeInline
          ? defaultCodeInline(tokens, idx, options, env, self)
          : self.renderToken(tokens, idx, options);
      };

      for (const ruleName of ['html_block', 'html_inline'] as const) {
        const defaultHtmlRule = md.renderer.rules[ruleName];
        md.renderer.rules[ruleName] = (tokens, idx, options, env, self) => {
          tokens[idx].content = rewriteHtmlMdLinks(tokens[idx].content);
          return defaultHtmlRule
            ? defaultHtmlRule(tokens, idx, options, env, self)
            : tokens[idx].content;
        };
      }

      const defaultLinkOpen = md.renderer.rules.link_open;
      md.renderer.rules.link_open = (tokens, idx, options, env, self) => {
        const token = tokens[idx];
        const hrefIndex = token.attrIndex('href');
        if (hrefIndex >= 0 && env?.relativePath) {
          const href = token.attrs![hrefIndex][1];
          if (
            href &&
            !href.startsWith('http://') &&
            !href.startsWith('https://') &&
            !href.startsWith('#') &&
            !href.startsWith('/')
          ) {
            const [rawPath, hash] = href.split('#');
            const dir = path.posix.dirname(env.relativePath);
            const resolved = path.posix.normalize(path.posix.join(dir === '.' ? '' : dir, rawPath));
            if (resolved.startsWith('../')) {
              const repoRel = resolved.replace(/^(\.\.\/)+/, '');
              const anchor = hash ? `#${hash}` : '';
              token.attrSet(
                'href',
                `https://github.com/BlackbirdWorks/semaffore/blob/main/${repoRel}${anchor}`,
              );
              token.attrSet('target', '_blank');
              token.attrSet('rel', 'noreferrer');
            }
          }
        }
        const rendered = defaultLinkOpen
          ? defaultLinkOpen(tokens, idx, options, env, self)
          : self.renderToken(tokens, idx, options);

        return rendered.replace(
          /href="((?!https?:\/\/)[^"#]*\/)?README(?:\.md)?(#[^"]*)?"/g,
          (_m, prefix = '', anchor = '') => `href="${prefix || './'}${anchor}"`,
        );
      };
    },
  },

  head: [
    ['meta', { name: 'color-scheme', content: 'light dark' }],
    ['link', { rel: 'icon', type: 'image/svg+xml', href: `${base}favicon.svg?v=2` }],
    ['link', { rel: 'preconnect', href: 'https://fonts.googleapis.com' }],
    ['link', { rel: 'preconnect', href: 'https://fonts.gstatic.com', crossorigin: '' }],
    [
      'link',
      {
        rel: 'stylesheet',
        href: 'https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@400;500;600;700&display=swap',
      },
    ],
    [
      'script',
      {},
      `try{const m=localStorage.getItem('semaffore_motion_pref');if(m==='paused'||m==='active'){document.documentElement.dataset.motion=m}}catch{}`,
    ],
    ['meta', { property: 'og:site_name', content: 'Semaffore' }],
    ['meta', { property: 'og:url', content: 'https://semaffore.blackbirdworks.dev/' }],
  ],

  themeConfig: {
    logo: '/logo.svg?v=2',
    siteTitle: 'Sema<abbr class="nav-ff" title="Feature Flag">FF</abbr>ore',

    search: {
      provider: 'local',
    },

    outline: {
      level: [2, 3],
      label: 'On this page',
    },

    docFooter: {
      prev: 'Previous',
      next: 'Next',
    },

    nav: [
      { text: 'Guide', link: '/overview', activeMatch: '^/(overview|relay-proxy)' },
      { text: 'Configure flags', link: '/configure-flags/create-flags', activeMatch: '^/configure-flags/' },
      { text: 'SDKs & OFREP', link: '/openfeature/ofrep', activeMatch: '^/(openfeature|tracking)/' },
      { text: 'Reference', link: '/reference/configuration', activeMatch: '^/(tooling|reference)/' },
      {
        text: version,
        items: [
          { text: 'Guide overview', link: '/overview' },
          { text: 'GitHub Releases', link: 'https://github.com/BlackbirdWorks/semaffore/releases' },
          { text: 'Semaphore Go SDK', link: 'https://github.com/BlackbirdWorks/semaphore' },
          { text: 'BlackbirdWorks', link: 'https://blackbirdworks.dev' },
        ],
      },
    ],

    sidebar: [
      {
        text: 'Getting started',
        collapsed: false,
        items: [
          { text: 'Overview', link: '/overview' },
          { text: 'Install', link: '/relay-proxy/install' },
          { text: 'Quick start', link: '/relay-proxy/getting-started' },
          { text: 'Quick start with S3', link: '/relay-proxy/getting-started-s3' },
          { text: 'S3 flags and Valkey segments', link: '/relay-proxy/s3-and-valkey' },
        ],
      },
      {
        text: 'Running the relay',
        collapsed: false,
        items: [
          { text: 'Bootstrap file', link: '/relay-proxy/bootstrap-config' },
          { text: 'Endpoints', link: '/relay-proxy/endpoints' },
          { text: 'Change streams', link: '/relay-proxy/streams' },
          { text: 'In-process evaluation', link: '/relay-proxy/in-process-evaluation' },
          { text: 'Public flag sets', link: '/relay-proxy/public-flag-sets' },
          { text: 'Security', link: '/relay-proxy/security' },
          { text: 'Run, reload and stop', link: '/relay-proxy/run-reload-stop' },
          { text: 'Probes, logs and telemetry', link: '/relay-proxy/probes-and-observability' },
          { text: 'Metrics', link: '/relay-proxy/metrics' },
          { text: 'Deploy on Kubernetes', link: '/relay-proxy/deployment' },
          { text: 'Troubleshooting', link: '/relay-proxy/troubleshooting' },
        ],
      },
      {
        text: 'Configure flags',
        collapsed: false,
        items: [
          { text: 'Flag format', link: '/configure-flags/create-flags' },
          { text: 'Targeting rules', link: '/configure-flags/target-with-flags' },
          { text: 'Rollouts', link: '/configure-flags/rollouts' },
          { text: 'Segments', link: '/configure-flags/segments' },
          { text: 'Writing segments & SDK', link: '/configure-flags/segments-sdk' },
        ],
      },
      {
        text: 'SDKs, OFREP & usage',
        collapsed: false,
        items: [
          { text: 'OFREP & client caching', link: '/openfeature/ofrep' },
          { text: 'OpenFeature SDKs', link: '/openfeature/sdks' },
          { text: 'Flag usage & collector', link: '/tracking/usage-and-collector' },
        ],
      },
      {
        text: 'CLI & Reference',
        collapsed: false,
        items: [
          { text: 'Check files (semaffore check)', link: '/tooling/check' },
          { text: 'Configuration reference', link: '/reference/configuration' },
          { text: 'Bootstrap keys & reload', link: '/reference/bootstrap-keys' },
          { text: 'Stream limits', link: '/reference/stream-limits' },
          { text: 'Differences from Semaphore', link: '/reference/differences-from-semaphore' },
        ],
      },
    ],

    socialLinks: [
      { icon: { svg: blackbirdLogoSvg }, link: 'https://blackbirdworks.dev', ariaLabel: 'BlackbirdWorks' },
      { icon: 'github', link: 'https://github.com/BlackbirdWorks/semaffore' },
    ],

    editLink: {
      pattern: 'https://github.com/BlackbirdWorks/semaffore/edit/main/docs/userguide/:path',
      text: 'Edit this page on GitHub',
    },

    footer: {
      message: 'Released under the MIT License.',
      copyright: 'Copyright © 2026 BlackbirdWorks',
    },
  },
});
