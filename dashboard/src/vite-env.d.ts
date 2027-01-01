/// <reference types="vite/client" />

// Defined by the versionStamp plugin in vite.config.ts (and mirrored in vitest.config.ts
// for tests). The UTC build stamp the version check compares /version.json against.
declare const __APP_VERSION__: string;
