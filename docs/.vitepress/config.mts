import { defineConfig } from 'vitepress';

export default defineConfig({
  base: '/cohort/',
  title: 'Cohort',
  description:
    'PostgreSQL-native data retention, legal holds, and data-subject erasure for EF Core 10.',
  cleanUrls: true,
  lastUpdated: true,
  themeConfig: {
    nav: [
      { text: 'Getting Started', link: '/getting-started' },
      { text: 'Guides', link: '/guides/retention-rules' },
      { text: 'Reference', link: '/reference/attributes' },
      { text: 'Architecture', link: '/misc/how-it-works' },
    ],
    search: {
      provider: 'local',
    },
    sidebar: [
      {
        text: 'Introduction',
        items: [
          { text: 'Getting Started', link: '/getting-started' },
        ],
      },
      {
        text: 'Guides',
        items: [
          { text: 'Retention Rules', link: '/guides/retention-rules' },
          { text: 'Policy Overrides', link: '/guides/policy-overrides' },
          {
            text: 'Strategies and Anonymisation',
            link: '/guides/strategies-and-anonymisation',
          },
          { text: 'Legal Holds', link: '/guides/legal-holds' },
          { text: 'Host Delete Guard', link: '/guides/host-delete-guard' },
          { text: 'Data-Subject Erasure', link: '/guides/erasure' },
          { text: 'Retirement Steps', link: '/guides/retirement-steps' },
          { text: 'Preview and CLI', link: '/guides/preview-and-cli' },
          { text: 'Tenant Isolation', link: '/guides/tenant-isolation' },
          { text: 'Running Retention', link: '/guides/running-retention' },
        ],
      },
      {
        text: 'Reference',
        items: [
          { text: 'Attributes', link: '/reference/attributes' },
          { text: 'Configuration', link: '/reference/configuration' },
          { text: 'Database Schema', link: '/reference/schema' },
          { text: 'Readiness', link: '/reference/readiness' },
        ],
      },
      {
        text: 'Under the Hood',
        items: [
          { text: 'How It Works', link: '/misc/how-it-works' },
          { text: 'Limitations', link: '/misc/limitations' },
        ],
      },
    ],
    socialLinks: [
      { icon: 'github', link: 'https://github.com/maxanstey-meridian/cohort' },
    ],
    footer: {
      message: 'Released under the MIT License.',
      copyright: 'Cohort v1.0',
    },
  },
});
