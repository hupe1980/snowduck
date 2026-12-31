# SnowDuck website

The landing page and guides are one Zola site. Install Zola 0.23.6, uv and just. From the repository root, run `just docs-serve` for live reload or `just docs` for the production build and example checks.

Edit guides in `site/content/docs/`. Set a unique title, description, sidebar label and weight. Use `@/docs/quickstart.md` for an internal Markdown destination so Zola can validate links and preserve the project path. The site check runs SQL blocks and self-contained Python examples.

Navigation, search and copy controls use plain JavaScript. The generated index loads on demand. The site serves DM Sans and Fraunces locally under the SIL Open Font License. License files live beside the fonts.

The Pages workflow checks pull requests and deploys `site/public/` from the default branch. The configured base URL is `https://hupe1980.github.io/snowduck`. GitHub Actions is the Pages source.
