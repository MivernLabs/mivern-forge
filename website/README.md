# Forge documentation site

This folder builds a local [Docusaurus](https://docusaurus.io/) site from Forge's
own Markdown. The pages come from the package `README.md`, `CONTRIBUTING.md`,
`docs/` and the example READMEs. Edit those files, not copies in this folder.

Links to source files, folders and other non-page files open on GitHub. A link
to a file that does not exist fails the build.

## Run it

The site needs Node.js 20 or later. The `.npmrc` file makes npm install only
releases that are at least seven days old.

```bash
npm ci
npm start
```

`npm start` serves the site at http://localhost:3000 and reloads on changes.
To check the full build, including links:

```bash
npm run build
npm run typecheck
```

The repository is private, so the site is not published.
