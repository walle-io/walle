import { defineCollection } from "astro:content";
import { docsLoader } from "@astrojs/starlight/loaders";
import { docsSchema } from "@astrojs/starlight/schema";
import { z } from "astro/zod";

export const collections = {
  docs: defineCollection({
    loader: docsLoader(),
    schema: docsSchema({
      // A short label the landing page's hero shows above its headline.
      // `heroCode` puts the config and CLI panel beside the hero (the landing page only).
      extend: z.object({
        eyebrow: z.string().optional(),
        heroCode: z.boolean().optional(),
      }),
    }),
  }),
};
