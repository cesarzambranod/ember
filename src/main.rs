//! Binario de Ember.
//!
//! El arranque real (configuración, listener y apagado ordenado) llega en la
//! historia H8 del plan `specs/stories.md`.

#![forbid(unsafe_code)]

fn main() {
    println!(
        "ember {} — scaffolding del MVP v0.1 listo",
        env!("CARGO_PKG_VERSION")
    );
}
