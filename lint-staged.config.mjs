const code = "*.{js,mjs,cjs,ts,mts,cts,tsx,jsx,vue}";
const format = "prettier --write --ignore-unknown";

export default {
  [code]: ["eslint --fix --no-warn-ignored", format],
  [`!(${code})`]: format,
};
