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
          "base-100": "#1b1e24",
          "base-200": "#131519",
          "base-300": "#0f1115",
          "base-content": "#edf0f5",
          primary: "#96b6ff",
          "primary-content": "#101e39",
          secondary: "#b7addf",
          "secondary-content": "#211935",
          accent: "#8ccdc6",
          "accent-content": "#0e2928",
          neutral: "#30353e",
          "neutral-content": "#e6e9ef",
          info: "#8abde9",
          success: "#78c8a2",
          warning: "#e6bc79",
          error: "#f08e91",
          "info-content": "#102434",
          "success-content": "#0c271e",
          "warning-content": "#31200d",
          "error-content": "#360f18",
          "--rounded-box": "0.625rem",
          "--rounded-btn": "0.375rem",
          "--rounded-badge": "0.3125rem",
          "--btn-focus-scale": "1",
          "--border-btn": "1px",
        },
      },
    ],
    logs: false,
  },
} satisfies Config;
