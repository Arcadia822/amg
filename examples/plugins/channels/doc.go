// Package channels holds the IM channel Apps as a module of their own, so a
// third-party platform SDK never enters the gateway's dependency graph: the
// gateway only speaks the stdio plugin protocol to these Apps.
//
// The lark App is the first one. Its own package builds the plugin binary the
// gateway installs; the root-level tests here drive the real gateway registry,
// Core and the real plugin process against an in-process fake Feishu platform,
// which is why this module is also where the channel acceptance suite lives.
package channels
