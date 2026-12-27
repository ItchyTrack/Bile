//! A written down scene that is loaded from a [`TestSource`](source::TestSource), and edited with the
//! [`SceneStore`](bile_scene::store::SceneStore).
//!
//! `setup` has the scene and what the tests do with it, `readers` has other requesters of the scene data.

mod readers;
mod setup;
mod source;

mod editing;
mod failures;
mod loading;
mod ownership;
mod random_edits;
mod reading;
