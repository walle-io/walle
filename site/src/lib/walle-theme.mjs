// The walle layer on top of starlight-theme-black. It runs after the theme and sidebar-topics
// plugins, so its component overrides win without the theme logging override warnings.

/** @type {Record<string, string>} */
const components = {
  // Starlight's own <head>, without the theme's <Font> tags: fonts come from @fontsource-variable.
  Head: "./src/components/Head.astro",
  Header: "./src/components/Header.astro",
  Hero: "./src/components/Hero.astro",
  // Starlight's own menu button and sidebar popover. The theme replaces them with a drawer that
  // lists one level of links, which drops nested groups such as the API's tags.
  MobileMenuToggle: "@astrojs/starlight/components/MobileMenuToggle.astro",
  PageTitle: "./src/components/PageTitle.astro",
  Sidebar: "./src/components/Sidebar.astro",
  SiteTitle: "./src/components/SiteTitle.astro",
};

/** @returns {import("@astrojs/starlight/types").StarlightPlugin} */
export default function walleTheme() {
  return {
    name: "walle-theme",
    hooks: {
      "config:setup"({ config, updateConfig, addIntegration }) {
        updateConfig({ components: { ...config.components, ...components } });
        addIntegration({
          name: "walle-theme-offline-fonts",
          hooks: {
            // The theme registers Geist with the Astro Fonts API, which downloads it at build time.
            // Builds must work offline, so drop those families; walle.css loads the local copies.
            "astro:config:setup"({ config: astroConfig }) {
              astroConfig.fonts = [];
            },
          },
        });
      },
    },
  };
}
