/*!
 * The production Playground assets embedded in the CoordinatorDB executable.
 *
 * The frontend sources and their npm toolchain live in `web/`; ordinary Rust builds use
 * the checked-in `web/dist` documents and do not require Node.js.
 */

#![cfg_attr(not(test), deny(clippy::unwrap_used))]

/** The Playground HTML document hosting the real CoordinatorDB console. */
pub const INDEX_HTML: &str = include_str!("../web/dist/index.html");

/** The bundled Playground JavaScript. */
pub const JAVASCRIPT: &str = include_str!("../web/dist/app.js");

/** The bundled Playground stylesheet. */
pub const STYLESHEET: &str = include_str!("../web/dist/style.css");
