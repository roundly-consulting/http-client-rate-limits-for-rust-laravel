//! The crate follows the package rules.

const DIR: &str = env!("CARGO_MANIFEST_DIR");

#[test]
fn runtime_dependencies_follow_the_policy() {
    // `async-trait` through the toolkit (D9); `rsa` comes with crypto (D10).
    testing_for_rust_laravel::deps::assert_runtime_deps_allowed(DIR, &["async-trait", "rsa", "p384", "p521"]);
}

#[test]
fn the_manifest_keeps_the_package_rules() {
    testing_for_rust_laravel::manifest::assert_manifest_conforms(DIR);
}

#[test]
fn the_crate_ships_no_language_files() {
    // Like the PHP twin: every message is operator-facing.
    assert!(!std::path::Path::new(DIR).join("resources/lang").exists());
}

#[test]
fn the_manager_reaches_every_action() {
    testing_for_rust_laravel::api::assert_manager_reaches_every_action(DIR, 5);
}
