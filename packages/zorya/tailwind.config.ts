import type { Config } from "tailwindcss";
import daisyui from "daisyui";

export default {
  content: ["./src/ui/**/*.{ts,tsx,html}"],
  theme: {
    extend: {},
  },
  plugins: [daisyui],
  daisyui: {
    themes: [
      {
        zorya: {
          "color-scheme": "dark",
          "base-100": "#242320",
          "base-200": "#191917",
          "base-300": "#121210",
          "base-content": "#f5efdf",
          primary: "#ffa568",
          "primary-content": "#321806",
          secondary: "#e7c88c",
          "secondary-content": "#281c0a",
          accent: "#8ec9bf",
          "accent-content": "#0e2928",
          neutral: "#393833",
          "neutral-content": "#f5efdf",
          info: "#95c7df",
          success: "#89c9a6",
          warning: "#f3c458",
          error: "#ff9083",
          "info-content": "#102434",
          "success-content": "#0c271e",
          "warning-content": "#31200d",
          "error-content": "#360f18",
          "--rounded-box": "0.25rem",
          "--rounded-btn": "0.1875rem",
          "--rounded-badge": "0.125rem",
          "--btn-focus-scale": "1",
          "--border-btn": "1px",
        },
      },
    ],
    logs: false,
  },
} satisfies Config;
